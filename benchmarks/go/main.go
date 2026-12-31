// Publishes a track or subscribes to it with mengelbart/moqtransport.
package main

import (
	"flag"
	"log"
	"os"

	quicgoquic "github.com/quic-go/quic-go"
)

var (
	flags     = flag.NewFlagSet("bench", flag.ExitOnError)
	port      = flags.Int("port", 0, "where the publisher listens")
	subs      = flags.Int("subs", 1, "how many subscribers there are")
	size      = flags.Int("size", 0, "bytes in an object")
	groupSize = flags.Int("group", 1, "objects in a group")
	rate      = flags.Float64("rate", 0, "objects in a second, or 0 for as fast as possible")
	shm       = flags.String("shm", "", "the file that is the shared memory")
	cert      = flags.String("cert", "", "the certificate")
	key       = flags.String("key", "", "its private key")
	web       = flags.String("transport", "quic", "how the subscribers connect: quic or webtransport. The publisher takes both")
	dgram     = flags.Int("datagrams", 0, "1 sends each object in a datagram rather than in the stream of its group")
	_         = flags.Int("draft", 23, "ignored, because the library only has this one")

	// 0 keeps the library's default.
	streamWindow     = flags.Uint64("stream-window", 0, "how many bytes can arrive on a stream before the application reads them")
	connectionWindow = flags.Uint64("connection-window", 0, "the same for a whole connection")
	streams          = flags.Int64("streams", 0, "how many groups can be open at once")
	_                = flags.Int("max-packet", 0, "ignored, because the library can't be told, and stops at 1452")
	_                = flags.String("congestion", "", "ignored, because the library only has Reno")
)

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// quicConfig has what the library needs, and the settings from the command line. The windows would grow to their size otherwise.
func quicConfig() *quicgoquic.Config {
	return &quicgoquic.Config{
		EnableDatagrams:                  true,
		EnableStreamResetPartialDelivery: true,
		MaxIncomingUniStreams:            *streams,
		InitialStreamReceiveWindow:       *streamWindow,
		MaxStreamReceiveWindow:           *streamWindow,
		InitialConnectionReceiveWindow:   *connectionWindow,
		MaxConnectionReceiveWindow:       *connectionWindow,
	}
}

func main() {
	must(flags.Parse(os.Args[2:]))
	must(openShared(*shm))
	if os.Args[1] == "pub" {
		publish()
	} else {
		subscribe()
	}
}
