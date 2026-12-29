// Command tickstore ingests a lob trade stream into per-symbol logs and queries
// them. It is the only package in the project that performs I/O.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jayrajadeja/tickstore/server"
	"github.com/jayrajadeja/tickstore/store"
	"github.com/jayrajadeja/tickstore/tick"
)

const (
	minInt64 = -1 << 63
	maxInt64 = 1<<63 - 1
)

func sideString(s tick.Side) string {
	if s == tick.Sell {
		return "sell"
	}
	return "buy"
}

func formatTick(t tick.Tick) string {
	return fmt.Sprintf("ts=%d price=%d qty=%d side=%s", t.TS, t.Price, t.Qty, sideString(t.Side))
}

// runIngest reads RecordSize-byte records from in until EOF and appends them to
// <dir>/<symbol>.log. A partial trailing record is an error (whole records read
// so far are still flushed).
// runIngest appends a record stream to symbol's log. With flush, every record is
// written through immediately (for slow live streams).
func runIngest(dir, symbol string, in io.Reader, flush bool) error {
	s := store.New(dir)
	a, err := s.OpenAppender(symbol)
	if err != nil {
		return err
	}
	r := bufio.NewReader(in)
	buf := make([]byte, tick.RecordSize)
	for {
		_, err := io.ReadFull(r, buf)
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			a.Close()
			return errors.New("truncated stream: partial final record")
		}
		if err != nil {
			a.Close()
			return err
		}
		t, derr := tick.Decode(buf)
		if derr != nil {
			a.Close()
			return derr
		}
		if aerr := a.Append(t); aerr != nil {
			a.Close()
			return aerr
		}
		if flush {
			if ferr := a.Flush(); ferr != nil {
				a.Close()
				return ferr
			}
		}
	}
	return a.Close()
}

// writeTicks renders ticks as text, one per line.
func writeTicks(out io.Writer, ticks []tick.Tick) error {
	w := bufio.NewWriter(out)
	for _, t := range ticks {
		if _, err := fmt.Fprintln(w, formatTick(t)); err != nil {
			return err
		}
	}
	return w.Flush()
}

// runQuery prints ticks as text: last N when last > 0, else the range [from,to].
func runQuery(dir, symbol string, from, to int64, last int, out io.Writer) error {
	s := store.New(dir)
	var (
		ticks []tick.Tick
		err   error
	)
	if last > 0 {
		ticks, err = s.Last(symbol, last)
	} else {
		ticks, err = s.Range(symbol, from, to)
	}
	if err != nil {
		return err
	}
	return writeTicks(out, ticks)
}

// runDump prints every record in the log as text.
func runDump(dir, symbol string, out io.Writer) error {
	ticks, err := store.New(dir).Range(symbol, minInt64, maxInt64)
	if err != nil {
		return err
	}
	return writeTicks(out, ticks)
}

// runReindex rebuilds the sparse index for symbol from its log.
func runReindex(dir, symbol string, out io.Writer) error {
	n, err := store.New(dir).Reindex(symbol)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "reindexed %s: %d index entries\n", symbol, n)
	return nil
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: tickstore <ingest|query|dump|reindex|serve> [flags]")
}

// runServe starts a read-only HTTP server over the store at dir and blocks until
// ctx is cancelled, then shuts down gracefully. When ready is non-nil, the actual
// listen address is sent on it once bound (useful with :0 in tests).
func runServe(dir, addr string, ctx context.Context, ready chan<- string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	cache := store.NewCached(dir)
	defer cache.Close()
	srv := &http.Server{Handler: server.Handler(cache)}
	if ready != nil {
		ready <- ln.Addr().String()
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	fmt.Fprintf(os.Stderr, "tickstore serve: listening on %s (dir=%s)\n", ln.Addr(), dir)
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "ingest":
		fs := flag.NewFlagSet("ingest", flag.ExitOnError)
		dir := fs.String("dir", "data", "data directory")
		symbol := fs.String("symbol", "", "symbol to ingest into")
		flush := fs.Bool("flush", false, "flush every record (live streams)")
		fs.Parse(args)
		if *symbol == "" {
			err = errors.New("ingest: --symbol is required")
		} else {
			err = runIngest(*dir, *symbol, os.Stdin, *flush)
		}
	case "query":
		fs := flag.NewFlagSet("query", flag.ExitOnError)
		dir := fs.String("dir", "data", "data directory")
		symbol := fs.String("symbol", "", "symbol to query")
		from := fs.Int64("from", minInt64, "range start (inclusive, logical TS)")
		to := fs.Int64("to", maxInt64, "range end (inclusive, logical TS)")
		last := fs.Int("last", 0, "return the last N ticks (exclusive with --from/--to)")
		fs.Parse(args)
		switch {
		case *symbol == "":
			err = errors.New("query: --symbol is required")
		case *last < 0:
			err = errors.New("query: --last must be non-negative")
		case *last > 0 && (*from != minInt64 || *to != maxInt64):
			err = errors.New("query: --last is exclusive with --from/--to")
		default:
			err = runQuery(*dir, *symbol, *from, *to, *last, os.Stdout)
		}
	case "dump":
		fs := flag.NewFlagSet("dump", flag.ExitOnError)
		dir := fs.String("dir", "data", "data directory")
		symbol := fs.String("symbol", "", "symbol to dump")
		fs.Parse(args)
		if *symbol == "" {
			err = errors.New("dump: --symbol is required")
		} else {
			err = runDump(*dir, *symbol, os.Stdout)
		}
	case "reindex":
		fs := flag.NewFlagSet("reindex", flag.ExitOnError)
		dir := fs.String("dir", "data", "data directory")
		symbol := fs.String("symbol", "", "symbol to reindex")
		fs.Parse(args)
		if *symbol == "" {
			err = errors.New("reindex: --symbol is required")
		} else {
			err = runReindex(*dir, *symbol, os.Stdout)
		}
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		dir := fs.String("dir", "data", "data directory")
		addr := fs.String("addr", ":8080", "listen address")
		fs.Parse(args)
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		err = runServe(*dir, *addr, ctx, nil)
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
