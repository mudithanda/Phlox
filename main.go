package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {

	addr := flag.String("addr", ":6380", "address to listen on")
	aofPath := flag.String("aof", "appendonly.aof", "append-only file (empty string turns persistence off)")
	fsync := flag.String("fsync", "everysec", "when to sync the AOF to disk: always, everysec or no")
	flag.Parse()

	policy, err := ParseFsyncPolicy(*fsync)
	if err != nil {
		log.Fatal(err)
	}

	srv := NewServer(*addr)
	if *aofPath != "" {
		if err := srv.EnableAOF(*aofPath, policy); err != nil {
			log.Fatal(err)
		}
	}
	if err := srv.Start(); err != nil {
		log.Fatal(err)
	}

	// Wait for Ctrl+C (or a termination signal), then shut down cleanly so the AOF is flushed to disk
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	log.Println("Shutting Down!!")
	srv.Close()
}
