package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"

	"github.com/mengelbart/moqtransport"
	"github.com/mengelbart/moqtransport/quic"
	"github.com/mengelbart/moqtransport/quic/quicgo"
	"github.com/mengelbart/moqtransport/quic/webtransportgo"
	quicgoquic "github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

func subscribe() {
	pem, err := os.ReadFile(*cert)
	must(err)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(pem)
	var all sync.WaitGroup
	for i := range *subs {
		all.Go(func() { read(i, roots) })
	}
	all.Wait()
}

func dial(ctx context.Context, roots *x509.CertPool) quic.Connection {
	address := fmt.Sprintf("127.0.0.1:%d", *port)
	security := &tls.Config{RootCAs: roots, ServerName: "localhost", NextProtos: []string{http3.NextProtoH3}}
	if *web == "webtransport" {
		dialer := webtransport.Transport{TLSClientConfig: security, QUICConfig: quicConfig(), ApplicationProtocols: []string{quic.MOQT23.String()}}
		_, session, err := dialer.Dial(ctx, "https://"+address+"/", nil)
		must(err)
		return webtransportgo.NewClient(session)
	}
	security.NextProtos = []string{quic.MOQT23.String()}
	connection, err := quicgoquic.DialAddr(ctx, address, security, quicConfig())
	must(err)
	return quicgo.NewClient(connection)
}

func read(index int, roots *x509.CertPool) {
	ctx := context.Background()
	session, err := moqtransport.NewSession(dial(ctx, roots), "", moqtransport.WithHandler(&handler{}))
	must(err)
	track, err := session.Subscribe(ctx, [][]byte{[]byte("bench")}, "data")
	must(err)
	add(ready, 1)

	m := newMeter(index)
	buffer := make([]byte, *size+1)
	for {
		o, err := track.ReadObject(ctx)
		if err != nil {
			if !stopped() {
				log.Print(err)
			}
			return
		}
		n, err := io.ReadFull(o.Payload, buffer)
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) { // The buffer has a byte too many, so this is what a whole object gives.
			log.Print(err)
			return
		}
		m.read(buffer[:n])
	}
}

// meter counts what one subscriber gets.
type meter struct {
	index                int
	next, bytes, objects uint64
	wantsDelays          bool
	numbers              map[uint64]struct{}
}

func newMeter(index int) *meter {
	m := &meter{index: index, wantsDelays: get(wantsDelays) == 1}
	if get(wantsMissing) == 1 {
		m.numbers = map[uint64]struct{}{}
	}
	return m
}

func (m *meter) read(payload []byte) {
	if m.wantsDelays {
		delay := now() - binary.LittleEndian.Uint64(payload)
		if i := add(delayCount, 1) - 1; i < maxDelays {
			set(delays+int(i), delay)
		}
	}
	number := binary.LittleEndian.Uint64(payload[8:])
	if number != m.next || len(payload) != *size {
		add(gaps, 1)
	}
	if m.numbers != nil {
		if len(m.numbers) == 0 {
			set(firstObject+m.index, number)
		}
		m.numbers[number] = struct{}{}
		set(differentObjects+m.index, uint64(len(m.numbers)))
	}
	m.next = number + 1
	m.bytes += uint64(len(payload))
	m.objects++
	set(bytesRead+m.index, m.bytes)
	set(objectsRead+m.index, m.objects)
}
