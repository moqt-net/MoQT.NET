package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/mengelbart/moqtransport"
	"github.com/mengelbart/moqtransport/quic"
	"github.com/mengelbart/moqtransport/quic/quicgo"
	"github.com/mengelbart/moqtransport/quic/webtransportgo"
	quicgoquic "github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

type handler struct {
	accepted chan *moqtransport.IncomingSubscribeRequest
}

func (h *handler) HandleGoAway(string, time.Duration) {}

func (h *handler) HandleSubscribe(r *moqtransport.IncomingSubscribeRequest) {
	must(r.Accept(moqtransport.NoObjects()))
	h.accepted <- r
}

// writer sends the objects to one subscriber, because the library has no call that sends them to all.
type writer struct {
	request  *moqtransport.IncomingSubscribeRequest
	subgroup *moqtransport.Subgroup
}

func (w *writer) write(number uint64, payload []byte) {
	if *dgram == 1 {
		must(w.request.SendDatagram(number, 0, 128, true, payload))
		return
	}
	perGroup := uint64(*groupSize)
	if number%perGroup == 0 {
		if w.subgroup != nil {
			must(w.subgroup.Close())
		}
		w.open(number / perGroup)
	}
	o, err := w.subgroup.OpenObject(number%perGroup, uint64(len(payload)))
	must(err)
	_, err = o.Write(payload)
	must(err)
	must(o.Close())
}

// open waits while the other side allows no more streams, which the library doesn't.
func (w *writer) open(id uint64) {
	for {
		var err error
		var full *quicgoquic.StreamLimitReachedError
		if w.subgroup, err = w.request.OpenSubgroup(id, 0, 128); !errors.As(err, &full) {
			must(err)
			return
		}
		time.Sleep(200 * time.Microsecond)
	}
}

type item struct {
	number  uint64
	payload []byte
}

func publish() {
	certificate, err := tls.LoadX509KeyPair(*cert, *key)
	must(err)
	listener, err := quicgoquic.ListenAddr(
		fmt.Sprintf("127.0.0.1:%d", *port),
		&tls.Config{Certificates: []tls.Certificate{certificate}, NextProtos: []string{quic.MOQT23.String(), http3.NextProtoH3}},
		quicConfig())
	must(err)
	h := &handler{make(chan *moqtransport.IncomingSubscribeRequest, *subs)}
	start := func(connection quic.Connection) {
		_, err := moqtransport.NewSession(connection, "", moqtransport.WithHandler(h))
		must(err)
	}
	mux := http.NewServeMux()
	web := webtransport.Server{H3: &http3.Server{Handler: mux}, ApplicationProtocols: []string{quic.MOQT23.String()}}
	webtransport.ConfigureHTTP3Server(web.H3)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		session, err := web.Upgrade(w, r)
		must(err)
		start(webtransportgo.NewServer(session))
	})
	go func() {
		for {
			connection, err := listener.Accept(context.Background())
			must(err)
			if connection.ConnectionState().TLS.NegotiatedProtocol == http3.NextProtoH3 {
				go func() { _ = web.ServeQUICConn(connection) }()
			} else {
				go start(quicgo.NewServer(connection))
			}
		}
	}()

	var writers []*writer
	for len(writers) < *subs {
		writers = append(writers, &writer{request: <-h.accepted})
	}
	for get(ready) < uint64(*subs) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond) // So that every subscription is running.
	writeAll(writers)
	os.Exit(0)
}

func writeAll(writers []*writer) {
	send := writers[0].write
	if len(writers) > 1 { // Each subscriber gets a goroutine, so that they don't wait for each other.
		var queues []chan item
		for _, w := range writers {
			queue := make(chan item, 16)
			queues = append(queues, queue)
			go func() {
				for i := range queue {
					w.write(i.number, i.payload)
				}
			}()
		}
		send = func(number uint64, payload []byte) {
			payload = append([]byte(nil), payload...)
			for _, queue := range queues {
				queue <- item{number, payload}
			}
		}
	}

	payload := make([]byte, *size)
	start := now()
	var slowest uint64
	for number := uint64(0); !stopped(); number++ {
		for get(pause) != 0 && !stopped() {
			time.Sleep(5 * time.Millisecond)
		}
		// The delays are from when the object was due, because a publisher that falls behind would hide them otherwise.
		var at uint64
		if *rate > 0 {
			at = start + uint64(float64(number)/(*rate)*1e9)
			time.Sleep(time.Duration(int64(at - now())))
			late := uint64(max(0, int64(now()-at)))
			add(lateSum, late)
			set(lateMax, max(get(lateMax), late))
		} else {
			slowest = waitForSubscribers((number+1)*uint64(*size), slowest)
			at = now()
		}
		binary.LittleEndian.PutUint64(payload, at)
		binary.LittleEndian.PutUint64(payload[8:], number)
		send(number, payload)
		set(written, number+1)
	}
}

// waitForSubscribers lets the writer get only so many bytes ahead of the slowest subscriber, and returns how far that one is.
// It's only one object until all of them have that one, because cloudflare/moq-rs drops what is written before a subscription really runs.
func waitForSubscribers(needed, slowest uint64) uint64 {
	mustWait := func() bool { return slowest == 0 && needed > uint64(*size) || needed-slowest > get(window) }
	for mustWait() && !stopped() {
		slowest = ^uint64(0)
		for i := range *subs {
			slowest = min(slowest, get(bytesRead+i))
		}
		if mustWait() {
			time.Sleep(time.Millisecond)
		}
	}
	return slowest
}
