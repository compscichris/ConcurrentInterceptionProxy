package main

/**
 * Author: compscichris
 * Date:11/2/2025
 * proxy.go is a golang program that takes the role of a proxy between clients and end hosts.
 * This program uses strategies from the provided files of chat.go and echo.go, which contain code from:
 * https://www.thepolyglotdeveloper.com/2017/05/network-sockets-with-the-go-programming-language/
 *
 */
import (
	"bufio"
	"bytes"
	"flag"
	"fmt"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type UriParts struct {
	uri      string
	hostname string
	pathname string
	port     int
}

// Client data structure to store socket connection and data
type Client struct {
	socket net.Conn
	data   chan []byte
}

// Client receiving data back
func (c *Client) receive() {
	for {
		message := make([]byte, 4096)
		n, err := c.socket.Read(message)
		//if error with socket
		if err != nil {
			//fmt.Println("Error with response")
			//fmt.Println(err)
			c.socket.Close()
			break
		}
		//if message isn't empty
		if n > 0 {
			fmt.Print("Received " + strconv.Itoa(n) + " bytes: " + string(message))

		}
	}
}

// Client receiving data back
func (c *Client) receiveP() (b []byte, bn int) {
	message := make([]byte, 4096)
	n := 0
	for {
		n, err := c.socket.Read(message)
		//if error with socket
		if err != nil {
			fmt.Println("Error with response")
			fmt.Println(err)
			c.socket.Close()
			break
		}
		//if message isn't empty
		if n > 0 {
			//fmt.Print("Received " + strconv.Itoa(n) + " bytes: " + string(message))
			c.socket.Close()
			return message, n
		}
	}
	return message, n
}

// Locking Logfile write mechanism
type Logger struct {
	mu      sync.Mutex
	logFile *os.File
}
type ClientManager struct {
	clients   map[*Client]bool
	clientMsg map[*Client][]byte //
	//broadcast  chan []byte
	broadcast  chan *Client
	register   chan *Client
	unregister chan *Client
	logger     *Logger
}

func (logger Logger) log(b []byte) {
	logger.mu.Lock()
	n, err := logger.logFile.Write(b)
	if err != nil {
		fmt.Println(err)
	} else {
		fmt.Println(strconv.Itoa(n))
	}
	defer logger.mu.Unlock()
}
func (clientList *ClientManager) start() {
	for {
		select {
		case connection := <-clientList.register:
			clientList.clients[connection] = true
			//fmt.Println("Added new connection!")
		case connection := <-clientList.unregister:
			if _, ok := clientList.clients[connection]; ok {
				close(connection.data)
				delete(clientList.clients, connection)
				//fmt.Println("A connection has terminated!")
			}
		case client := <-clientList.broadcast:

			message, ok := clientList.clientMsg[client]
			if ok {
				select {
				case client.data <- message:
					clientList.clientMsg[client] = nil
				default:
					close(client.data)
					delete(clientList.clients, client)
				}
			} else {
				fmt.Println("No sendback")
			}

		}
	}
}

// A method that expands that number of requests we can enter
func detectHTTP(message []byte) (b bool) {
	if string(message[0:3]) == "GET" || string(message[0:4]) == "POST" || string(message[0:7]) == "CONNECT" || string(message[0:3]) == "PUT" {
		return true
	}
	return false
}

// Server RECEIVING FUNCTION
func (clientList *ClientManager) receive(client *Client) {
	for {
		message := make([]byte, 4096)
		n, err := client.socket.Read(message)
		if err != nil {
			clientList.unregister <- client
			client.socket.Close()
			break
		}
		if n > 0 {
			//fmt.Println("RECEIVED: " + string(message))
			if detectHTTP(message) {
				uri := &UriParts{}
				var requestParts = strings.Split(strings.TrimSpace(string(message)), " ")
				uri.uri = requestParts[1]
				if uri.parseURI() == true {
					dialString := uri.hostname + ":" + strconv.Itoa(uri.port)
					//fmt.Println(dialString)
					//attempt communication with the end server
					connection, err := net.Dial("tcp", dialString)
					if err != nil {
						fmt.Println(err)
					}
					defer connection.Close()
					endhost := &Client{socket: connection}
					version := string(bytes.Trim([]byte(filterNewLines(requestParts[2])), "\x00"))
					requestStr := requestParts[0] + " /" + uri.pathname + " " + version + "\r\n"
					hostStr := "Host: " + uri.hostname + "\r\n"
					connStr := "Connection: close\r\n"
					connection.Write([]byte(requestStr + hostStr + connStr + "\r\n"))
					endhostRes, n := endhost.receiveP()
					//date is found in results.
					//output := parseResponse(endhostRes)
					//output := time.Now().Format("Sun 09 Nov 2025 05:12:37 GMT")
					output := time.Now().Format("Mon 02 Jan 2006 15:04:05 GMT") + " "
					output += strings.Split(connection.RemoteAddr().String(), ":")[0] + " "
					output += uri.uri + " "
					output += strconv.Itoa(n) + "\n"
					//fmt.Println(output)
					clientList.logger.logFile.Write([]byte(output))
					endMsg := "\nReceived " + strconv.Itoa(n) + " bytes: \n"
					clientList.clientMsg[client] = slices.Concat([]byte(endMsg), endhostRes)
					clientList.broadcast <- client
				}
			} else {
				//fmt.Println("Not HTTP request")
			}
		}
	}
}

// Server REPLY
func (clientList *ClientManager) send(client *Client) {
	for {
		select {
		case message, ok := <-client.data:
			if !ok {
				return
			}
			client.socket.Write(message)
		}
	}
}

/**
 * Newline trimmer provided by Bryan
 */
func filterNewLines(s string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case 0x000A, 0x000B, 0x000C, 0x000D, 0x0085, 0x2028, 0x2029:
			return -1
		default:
			return r
		}
	}, s)
}

/**
 * URI parser provided by Bryan
 */
func (uri *UriParts) parseURI() bool {
	if !strings.HasPrefix(uri.uri, "http://") && !strings.HasPrefix(uri.uri, "https://") {
		//fmt.Println(uri.uri)
		uri.hostname = ""
		return false
	}
	var testsplit = strings.Split(uri.uri, "/")
	if strings.Contains(testsplit[2], ":") {
		var hostsplit = strings.Split(testsplit[2], ":")
		testsplit[2] = hostsplit[0]
		hostsplit[1] = string(bytes.Trim([]byte(filterNewLines(hostsplit[1])), "\x00"))
		port, err := strconv.Atoi(hostsplit[1])
		if err != nil {
			fmt.Println(err)
			return false
		}
		uri.port = port
	} else {
		if strings.HasPrefix(uri.uri, "https://") {
			uri.port = 443
		} else {
			uri.port = 80
		}
	}
	uri.hostname = testsplit[2]
	var paths = strings.SplitAfterN(uri.uri, "/", 4)
	if len(paths) >= 4 {
		uri.pathname = string(bytes.Trim([]byte(filterNewLines(paths[3])), "\x00"))
	} else {
		uri.pathname = ""
	}
	return true
}

func main() {
	flagMode := flag.String("mode", "proxy", "start in client, server, or proxy mode")
	if len(os.Args) != 2 {
		fmt.Println("Expected format: ./proxy [port]")
		return
	}
	port := os.Args[1]
	flag.Parse()
	match, _ := regexp.Match("[0-9]+", []byte(port))
	if match != true {
		fmt.Println("Port value format incorrect")
		return
	}
	if *flagMode == "server" { //not used for this project
		fmt.Println("Server initializing")
		server(port)
	} else if *flagMode == "client" { //not used for this project
		fmt.Println("Client initializing")
		client()
	} else if *flagMode == "proxy" { //Proxy start entry point
		fmt.Println("Proxy initializing")
		//start connection to a server
		server(port)
	}

}
func server(port string) {
	fmt.Println("Port: " + port)
	listener, error := net.Listen("tcp", ":"+port)
	if error != nil {
		fmt.Println(error)
		return
	}
	fd, _ := os.OpenFile("proxy.log", os.O_CREATE|os.O_WRONLY, 0644)
	logger := Logger{
		mu:      sync.Mutex{},
		logFile: fd,
	}
	clientList := ClientManager{
		clients:    make(map[*Client]bool),
		clientMsg:  make(map[*Client][]byte),
		broadcast:  make(chan *Client),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		logger:     &logger,
	}
	go clientList.start()
	for {
		connection, error := listener.Accept()
		if error != nil {
			fmt.Println(error)
		} else {
			client := &Client{socket: connection, data: make(chan []byte)}
			//add client to the list of clients connected
			clientList.register <- client
			go clientList.receive(client)
			go clientList.send(client)
		}
	}
	logger.logFile.Close()
}

func client() {
	connection, err := net.Dial("tcp", "localhost:12345")
	if err != nil {
		fmt.Println(err)
	}
	client := &Client{socket: connection}
	go client.receive()
	for {
		reader := bufio.NewReader(os.Stdin)
		message, _ := reader.ReadString('\n')
		connection.Write([]byte(strings.TrimRight(message, "\n")))
	}
}
