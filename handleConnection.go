package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/sandertv/go-raknet"
	"github.com/sandertv/gophertunnel/minecraft"
	"github.com/sandertv/gophertunnel/minecraft/protocol/login"
	"github.com/sandertv/gophertunnel/minecraft/protocol/packet"
)

func handleConnection(conn net.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()
	serverConn, err := raknet.DialContext(ctx, os.Getenv("REMOTE_ADDR"))
	if err != nil {
		fmt.Println(err)
		return
	}

	decode := true
	var stopDecoding sync.Once

	clientDec := packet.NewDecoder(conn)
	serverDec := packet.NewDecoder(serverConn)

	// client->server
	go func() {
		pool := packet.NewClientPool()
		buf := make([]byte, 1024*1024*3)
		defer func() {
			err := recover()
			if err != nil {
				log.Printf("panic in client decoder:\t%v\n", err)
			}
			log.Println("client decoder closed")
			_ = conn.Close()
			_ = serverConn.Close()
		}()
		for {
			// clone buf;
			lastBuf := make([]byte, len(buf))
			copy(lastBuf, buf)
			n, err := conn.Read(buf)
			if err != nil {
				log.Printf("Error reading from connection %s:\t%v\n", conn.RemoteAddr().String(), err)
				return
			}
			lastBuf = nil
			if !decode {
				nW, err := serverConn.Write(buf[:n])
				if err != nil {
					if strings.Contains(err.Error(), "use of closed network connection") {
						return
					}
					fmt.Println("\t", err)
					return
				}
				if nW != n {
					fmt.Printf("\tfailed to write all bytes to server, wrote %d bytes expected %d\n", nW, n)
					return
				}
				continue
			}
			packets, err := clientDec.DecodeData(buf[:n])
			if err != nil {
				fmt.Println(err)
				return
			}
			if len(packets) == 0 {
				continue
			}
			for _, packetV := range packets {
				pk, err := minecraft.ParseData(packetV, nil)
				if err != nil {
					fmt.Println(err)
					return
				}
				packetV, err := pk.DecodePool(&pool)
				if err != nil {
					fmt.Println(err)
					return
				}
				switch pk := packetV.(type) {
				case *packet.Login:
					identityData, clientData, _, err := login.Parse(pk.ConnectionRequest)
					if err != nil {
						fmt.Printf("\tparse login request: %v\n", err)
						return
					}
					log.Printf("login successful from %s\n", conn.RemoteAddr().String())
					fmt.Printf("\tidentity: %s (%s)\n", identityData.DisplayName, identityData.XUID)
					fmt.Printf("\tdevice: %s (%s)\n", clientData.DeviceModel, clientData.DeviceID)
					fmt.Printf("\tpfid: %s\n", clientData.PlayFabID)
				}
			}
			nW, err := serverConn.Write(buf[:n])
			if err != nil {
				fmt.Println("\t", err)
				return
			}
			if nW != n {
				fmt.Printf("\tfailed to write all bytes to server, wrote %d bytes expected %d\n", nW, n)
				return
			}
		}
	}()

	buf := make([]byte, 1024*1024*3)
	pool := packet.NewServerPool()
	for {
		n, err := serverConn.Read(buf)
		if err != nil {
			if strings.Contains(err.Error(), " use of closed network connection") {
				return
			}
			log.Printf("Error reading from server connection %s:\t%v\n", conn.RemoteAddr().String(), err)
			return
		}
		if !decode {
			nW, err := conn.Write(buf[:n])
			if err != nil {
				fmt.Println("\t", err)
				return
			}
			if nW != n {
				fmt.Printf("\tfailed to write all bytes to clients, wrote %d bytes expected %d\n", nW, n)
				return
			}
			continue
		}
		packets, err := serverDec.DecodeData(buf[:n])
		if err != nil {
			fmt.Println(err)
			return
		}
		if len(packets) == 0 {
			continue
		}
		for _, packetData := range packets {
			pk, err := minecraft.ParseData(packetData, nil)
			if err != nil {
				fmt.Println(err)
				return
			}
			packetV, err := pk.DecodePool(&pool)
			if err != nil {
				fmt.Println(err)
				return
			}
			switch pk := packetV.(type) {
			case *packet.NetworkSettings:
				alg, ok := packet.CompressionByID(pk.CompressionAlgorithm)
				if !ok {
					fmt.Println(fmt.Errorf("unknown compression algorithm %v", pk.CompressionAlgorithm))
					return
				}
				clientDec.EnableCompression(alg, math.MaxInt)
				serverDec.EnableCompression(alg, math.MaxInt)
			case *packet.ServerToClientHandshake:
				stopDecoding.Do(func() {
					decode = false
				})
			}
		}
		nW, err := conn.Write(buf[:n])
		if err != nil {
			fmt.Println("\t", err)
			return
		}
		if nW != n {
			fmt.Printf("\tfailed to write all bytes to clients, wrote %d bytes expected %d\n", nW, n)
			return
		}
	}
}
