package main

import (
	"bytes"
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
	order := inOrder{waiting: map[uint64][][]byte{}}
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
		if *dgram == 1 {
			m.read(buffer[:n])
		} else {
			order.add(o.GroupID, buffer[:n], m.read)
		}
	}
}

// inOrder gives one group after another, like MoQT.NET and moq-dev/moq do. The library gives objects as they arrive.
type inOrder struct {
	group   uint64
	objects int // How many of the group have been read.
	waiting map[uint64][][]byte
}

// With a rate, an object that never comes would hold up all others. The gap is counted.
const maxWaitingGroups = 1000

func (o *inOrder) add(group uint64, payload []byte, read func([]byte)) {
	if group > o.group {
		o.waiting[group] = append(o.waiting[group], bytes.Clone(payload))
	} else {
		read(payload)
		if group == o.group {
			o.objects++
		}
	}
	for *groupSize == o.objects || len(o.waiting) > maxWaitingGroups {
		o.group++
		o.objects = len(o.waiting[o.group])
		for _, payload := range o.waiting[o.group] {
			read(payload)
		}
		delete(o.waiting, o.group)
	}
}

// meter counts what one subscriber gets.
type meter struct {
	index                int
	next, total, objects uint64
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
	m.total += uint64(len(payload))
	m.objects++
	set(bytesRead+m.index, m.total)
	set(objectsRead+m.index, m.objects)
}
