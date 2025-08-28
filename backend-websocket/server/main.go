package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/gorilla/websocket"
)

type WebSocketServer struct {
	upgrader     websocket.Upgrader
	connections  map[*websocket.Conn]bool
	mutex        sync.RWMutex
	activeConns  int64
	statsdClient *statsd.Client
}

type Message struct {
	Type      string    `json:"type"`
	Name      string    `json:"name,omitempty"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

func NewWebSocketServer() *WebSocketServer {
	// Setup StatsD client
	statsdClient, err := statsd.New("localhost:8125")
	if err != nil {
		log.Printf("⚠️  Failed to create StatsD client: %v", err)
		statsdClient = nil
	}

	return &WebSocketServer{
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool {
				return true // 🚨 TODO: batasi asal domain untuk production
			},
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
		},
		connections:  make(map[*websocket.Conn]bool),
		statsdClient: statsdClient,
	}
}

func (ws *WebSocketServer) handleConnection(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	// Upgrade HTTP connection to WebSocket
	conn, err := ws.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("❌ WebSocket upgrade failed: %v", err)
		return
	}
	defer conn.Close()

	// Add connection
	ws.mutex.Lock()
	ws.connections[conn] = true
	activeCount := atomic.AddInt64(&ws.activeConns, 1)
	ws.mutex.Unlock()

	log.Printf("✅ New connection established. Active: %d", activeCount)

	if ws.statsdClient != nil {
		_ = ws.statsdClient.Incr("websocket.connection.established", []string{}, 1)
		_ = ws.statsdClient.Gauge("websocket.connections.active", float64(activeCount), []string{}, 1)
	}

	defer func() {
		// Remove connection
		ws.mutex.Lock()
		delete(ws.connections, conn)
		activeCount := atomic.AddInt64(&ws.activeConns, -1)
		ws.mutex.Unlock()

		if ws.statsdClient != nil {
			_ = ws.statsdClient.Incr("websocket.connection.closed", []string{}, 1)
			_ = ws.statsdClient.Gauge("websocket.connections.active", float64(activeCount), []string{}, 1)
		}

		duration := time.Since(start)
		log.Printf("🔌 Connection closed. Duration: %v | Active left: %d", duration, activeCount)
	}()

	// Handle messages
	for {
		messageStart := time.Now()

		var msg Message
		err := conn.ReadJSON(&msg)
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("⚠️ WebSocket error: %v", err)
			}
			break
		}

		var response Message
		switch msg.Type {
		case "hello":
			response = Message{
				Type:      "hello_response",
				Message:   fmt.Sprintf("Hello, %s! (WebSocket)", msg.Name),
				Timestamp: time.Now(),
			}
		case "ping":
			response = Message{
				Type:      "pong",
				Message:   "pong",
				Timestamp: time.Now(),
			}
		default:
			response = Message{
				Type:      "error",
				Message:   "Unknown message type",
				Timestamp: time.Now(),
			}
		}

		if err := conn.WriteJSON(response); err != nil {
			log.Printf("❌ Write error: %v", err)
			break
		}

		// Send latency metrics
		if ws.statsdClient != nil {
			latency := time.Since(messageStart)
			_ = ws.statsdClient.Timing("websocket.message.latency", latency, []string{"type:" + msg.Type}, 1)
			_ = ws.statsdClient.Incr("websocket.message.count", []string{"type:" + msg.Type, "status:success"}, 1)
		}
	}
}

func (ws *WebSocketServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	activeCount := atomic.LoadInt64(&ws.activeConns)

	response := map[string]interface{}{
		"status":             "healthy",
		"active_connections": activeCount,
		"timestamp":          time.Now(),
		"server_type":        "websocket",
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(response)
}

func main() {
	// Optimize concurrency
	runtime.GOMAXPROCS(runtime.NumCPU())

	server := NewWebSocketServer()

	// Routes
	http.HandleFunc("/ws", server.handleConnection)
	http.HandleFunc("/health", server.handleHealth)

	// Simple client page
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		html := `<!DOCTYPE html>
<html>
<head><title>WebSocket Test Client</title></head>
<body>
    <div id="messages"></div>
    <input type="text" id="messageInput" placeholder="Enter message">
    <button onclick="sendMessage()">Send</button>
    <script>
        const ws = new WebSocket('ws://localhost:9003/ws');
        const messages = document.getElementById('messages');
        ws.onmessage = e => { 
            const msg = JSON.parse(e.data);
            messages.innerHTML += '<div>' + JSON.stringify(msg) + '</div>';
        };
        function sendMessage() {
            const input = document.getElementById('messageInput');
            const msg = { type: 'hello', name: input.value, timestamp: new Date() };
            ws.send(JSON.stringify(msg));
            input.value = '';
        }
    </script>
</body>
</html>`
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(html))
	})

	log.Printf("🚀 WebSocket server running on :9003")
	log.Printf("   ➡ ws://localhost:9003/ws")
	log.Printf("   ➡ http://localhost:9003/health")
	log.Printf("   ➡ http://localhost:9003/ (test client)")

	if err := http.ListenAndServe(":9003", nil); err != nil {
		log.Fatalf("❌ Server failed: %v", err)
	}
}
