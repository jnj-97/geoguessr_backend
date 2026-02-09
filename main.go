package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// Message represents the JSON structure for client messages
type Message struct {
	Type      string                 `json:"type"`
	Content   string                 `json:"content"`
	Sender    string                 `json:"sender"`
	Room      string                 `json:"room"`
	Timestamp time.Time              `json:"timestamp"`
	Data      map[string]interface{} `json:"data,omitempty"`
}

type Client struct {
	conn *websocket.Conn
	room string
	send chan []byte
	id   string
}

type Room struct {
	name    string
	clients map[*Client]bool
	mu      sync.RWMutex
}

type Hub struct {
	rooms map[string]*Room
	mu    sync.RWMutex
}

var hub = &Hub{
	rooms: make(map[string]*Room),
}

// generateClientID creates a random client ID
func generateClientID() string {
	bytes := make([]byte, 8)
	if _, err := rand.Read(bytes); err != nil {
		return fmt.Sprintf("user_%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("user_%s", hex.EncodeToString(bytes))
}

func (h *Hub) getOrCreateRoom(roomName string) *Room {
	h.mu.Lock()
	defer h.mu.Unlock()

	if room, exists := h.rooms[roomName]; exists {
		return room
	}

	room := &Room{
		name:    roomName,
		clients: make(map[*Client]bool),
	}
	h.rooms[roomName] = room
	return room
}

func (r *Room) addClient(client *Client) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clients[client] = true
	fmt.Printf("Client '%s' joined room '%s'. Total clients: %d\n", client.id, r.name, len(r.clients))
}

func (r *Room) removeClient(client *Client) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.clients[client]; exists {
		delete(r.clients, client)
		close(client.send)
		fmt.Printf("Client '%s' left room '%s'. Total clients: %d\n", client.id, r.name, len(r.clients))
	}
}

func (r *Room) broadcast(message []byte, sender *Client) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	for client := range r.clients {
		if client != sender {
			select {
			case client.send <- message:
			default:
				fmt.Printf("Failed to send to client '%s'\n", client.id)
			}
		}
	}
}

func (c *Client) writePump() {
	defer c.conn.Close()

	for message := range c.send {
		err := c.conn.WriteMessage(websocket.TextMessage, message)
		if err != nil {
			fmt.Println("Error writing message:", err)
			return
		}
	}
}

func (c *Client) sendJSON(msg Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	select {
	case c.send <- data:
		return nil
	default:
		return fmt.Errorf("send channel full")
	}
}

// CORS middleware
func corsMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next(w, r)
	}
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	fmt.Println("\n=== Incoming WebSocket Request ===")
	fmt.Printf("Remote Address: %s\n", r.RemoteAddr)
	fmt.Printf("Method: %s\n", r.Method)
	fmt.Printf("URL Path: %s\n", r.URL.Path)
	fmt.Printf("URL Query: %s\n", r.URL.RawQuery)
	fmt.Printf("Headers:\n")
	for name, values := range r.Header {
		for _, value := range values {
			fmt.Printf("  %s: %s\n", name, value)
		}
	}

	roomName := r.URL.Query().Get("room")
	if roomName == "" {
		roomName = "lobby"
	}
	fmt.Printf("Room: %s\n", roomName)

	fmt.Println("Attempting to upgrade connection...")
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Printf("❌ ERROR upgrading connection: %v\n", err)
		return
	}
	fmt.Println("✅ Connection upgraded successfully!")

	clientID := generateClientID()
	fmt.Printf("Generated client ID: %s\n", clientID)

	client := &Client{
		conn: conn,
		room: roomName,
		send: make(chan []byte, 256),
		id:   clientID,
	}

	room := hub.getOrCreateRoom(roomName)
	room.addClient(client)

	go client.writePump()

	welcomeMsg := Message{
		Type:      "connection",
		Content:   fmt.Sprintf("Connected to room '%s'", roomName),
		Sender:    "server",
		Room:      roomName,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"client_id": clientID,
			"room":      roomName,
		},
	}
	fmt.Printf("Sending welcome message to client %s\n", clientID)
	client.sendJSON(welcomeMsg)

	joinMsg := Message{
		Type:      "user_joined",
		Content:   fmt.Sprintf("%s joined the room", clientID),
		Sender:    "server",
		Room:      roomName,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"user_id": clientID,
		},
	}
	joinData, _ := json.Marshal(joinMsg)
	room.broadcast(joinData, client)

	defer func() {
		leaveMsg := Message{
			Type:      "user_left",
			Content:   fmt.Sprintf("%s left the room", clientID),
			Sender:    "server",
			Room:      roomName,
			Timestamp: time.Now(),
			Data: map[string]interface{}{
				"user_id": clientID,
			},
		}
		leaveData, _ := json.Marshal(leaveMsg)
		room.broadcast(leaveData, client)

		room.removeClient(client)
		conn.Close()
	}()

	fmt.Printf("Client '%s' connected to room '%s'\n", clientID, roomName)

	for {
		messageType, rawMessage, err := conn.ReadMessage()
		if err != nil {
			fmt.Println("Error reading message:", err)
			break
		}

		if messageType == websocket.TextMessage {
			var incomingMsg Message
			err := json.Unmarshal(rawMessage, &incomingMsg)
			if err != nil {
				fmt.Printf("Error parsing JSON from client '%s': %v\n", clientID, err)

				errorMsg := Message{
					Type:      "error",
					Content:   "Invalid JSON format",
					Sender:    "server",
					Room:      roomName,
					Timestamp: time.Now(),
				}
				client.sendJSON(errorMsg)
				continue
			}

			incomingMsg.Sender = clientID
			incomingMsg.Room = roomName
			incomingMsg.Timestamp = time.Now()

			fmt.Printf("Message received in room '%s' from '%s': Type=%s, Content=%s\n",
				roomName, clientID, incomingMsg.Type, incomingMsg.Content)

			broadcastData, err := json.Marshal(incomingMsg)
			if err != nil {
				fmt.Printf("Error marshaling message: %v\n", err)
				continue
			}

			room.broadcast(broadcastData, client)
		}
	}
}

func main() {
	// Test endpoint
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "Server is running!")
	})

	// Apply CORS middleware
	http.HandleFunc("/ws", corsMiddleware(handleWebSocket))

	fmt.Println("WebSocket server started on :6001")
	fmt.Println("Connect with: ws://localhost:6001/ws?room=ROOM_NAME")
	fmt.Println("Health check: http://localhost:6001/health")

	err := http.ListenAndServe(":6001", nil)
	if err != nil {
		log.Fatal("Error starting server:", err)
	}
}