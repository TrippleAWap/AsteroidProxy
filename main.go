package main

import (
	"context"
	"fmt"
	"log"
	_ "net"
	"os"
	_ "strconv"
	"time"

	"github.com/joho/godotenv"

	"github.com/sandertv/go-raknet"
)

func init() {
	if err := godotenv.Load(); err != nil {
		panic(err)
	}
}

func main() {
	listener, err := raknet.ListenConfig{
		BlockDuration: time.Minute * 5,
	}.Listen(os.Getenv("LOCAL_ADDR"))
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("Server started on %s\n", listener.Addr().String())
	fmt.Printf("\tRemote Address: %s\n", os.Getenv("REMOTE_ADDR"))
	ctx, canc := context.WithTimeout(context.Background(), time.Second*5)
	defer canc()

	pong, err := raknet.PingContext(ctx, os.Getenv("REMOTE_ADDR"))
	if err != nil {
		log.Fatalln(err)
	}

	go func() {
		pongTicker := time.NewTicker(time.Second * 5)
		defer pongTicker.Stop()
		for {
			select {
			case <-pongTicker.C:
				ctx, canc := context.WithTimeout(context.Background(), time.Second*5)
				pong, err = raknet.PingContext(ctx, os.Getenv("REMOTE_ADDR"))
				canc()
			}
		}
	}()
	go func() {
		ticker := time.NewTicker(time.Second * 3)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				listener.PongData(pong)
			}
		}
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Error accepting connection: %s\n", err)
			continue
		}
		go handleConnection(conn)
	}
}
