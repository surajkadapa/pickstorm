package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

type Config struct {
	RedisURL  string `json:"redis_url"`
	SMTPHost  string `json:"smtp_host"`
	SMTPPort  int    `json:"smtp_port"`
	SMTPUser  string `json:"smtp_user"`
	SMTPPass  string `json:"smtp_pass"`
	FromEmail string `json:"from_email"`
	SiteURL   string `json:"site_url"`
}

var (
	rdb     *redis.Client
	ctx     = context.Background()
	cfg     Config
	teamMap map[string]string
	luaSha  string
)

// ----------------------- INITIALIZATION -----------------------

func loadConfig() {
	f, err := os.Open("config.json")
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	json.NewDecoder(f).Decode(&cfg)
}

func loadTeams() {
	teamMap = make(map[string]string)
	f, err := os.Open("teams.csv")
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.Read() 
	for {
		rec, err := r.Read()
		if err != nil {
			break
		}
		teamMap[strings.TrimSpace(rec[0])] = strings.TrimSpace(rec[1])
	}
}

func connectRedis() {
	opts := &redis.Options{Addr: cfg.RedisURL}
	rdb = redis.NewClient(opts)
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}
}

func loadSelectionState() {
	exists, _ := rdb.Exists(ctx, "selection:enabled").Result()
	if exists == 0 {
		rdb.Set(ctx, "selection:enabled", "0", 0)
		log.Println("Initialized selection state to disabled")
	} else {
		state, _ := rdb.Get(ctx, "selection:enabled").Result()
		log.Println("Selection state loaded:", state)
	}
}

func loadLua() {
	script, err := os.ReadFile("reserve.lua")
	if err != nil {
		log.Fatal(err)
	}
	luaSha, err = rdb.ScriptLoad(ctx, string(script)).Result()
	if err != nil {
		log.Fatal(err)
	}
	log.Println("Loaded Lua script:", luaSha)
}

// ----------------------- MAIL RELAY -----------------------

const relayAddr = "100.102.21.101:5555" 

func sendMail(to, subject, body string) {
	msg := map[string]string{
		"to":      to,
		"subject": subject,
		"body":    body,
	}
	data, _ := json.Marshal(msg)
	conn, err := net.Dial("tcp", relayAddr)
	if err != nil {
		log.Println("mail relay conn error:", err)
		return
	}
	defer conn.Close()
	conn.Write(data)
	buf := make([]byte, 64)
	n, _ := conn.Read(buf)
	log.Println("relay resp:", string(buf[:n]))
}

// ----------------------- WEBSOCKET HUB -----------------------

type Hub struct {
	conns map[*websocket.Conn]bool
	add   chan *websocket.Conn
	del   chan *websocket.Conn
	send  chan []byte
}

var hub = Hub{
	conns: make(map[*websocket.Conn]bool),
	add:   make(chan *websocket.Conn),
	del:   make(chan *websocket.Conn),
	send:  make(chan []byte, 32),
}

func runHub() {
	for {
		select {
		case c := <-hub.add:
			hub.conns[c] = true
		case c := <-hub.del:
			delete(hub.conns, c)
			c.Close()
		case msg := <-hub.send:
			for c := range hub.conns {
				c.WriteMessage(websocket.TextMessage, msg)
			}
		}
	}
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade:", err)
		return
	}
	hub.add <- conn
	defer func() { hub.del <- conn }()
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

// ----------------------- HANDLERS -----------------------

func studentPage(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.URL.Path, "/student/")
	teamID, err := rdb.HGet(ctx, "token:"+token, "team_id").Result()
	if err != nil {
		http.Error(w, "invalid token", 404)
		return
	}
	html, err := os.ReadFile("static/student.html")
	if err != nil {
		http.Error(w, "page missing", 500)
		return
	}
	page := strings.ReplaceAll(string(html), "{{TEAM_ID}}", teamID)
	page = strings.ReplaceAll(page, "{{TOKEN}}", token)
	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(page))
}

func pickHandler(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.URL.Path, "/api/pick/")
	projectID := r.URL.Query().Get("project")
	if projectID == "" {
		http.Error(w, "project id required", 400)
		return
	}

	enabled, _ := rdb.Get(ctx, "selection:enabled").Result()
	if enabled != "1" {
		http.Error(w, "Selection is not open yet", 403)
		return
	}

	ts := strconv.FormatInt(time.Now().Unix(), 10)
	res, err := rdb.EvalSha(ctx, luaSha, []string{}, token, projectID, ts).Result()
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	loc, _ := time.LoadLocation("Asia/Kolkata")
	now := time.Now().In(loc)
	teamID, _ := rdb.HGet(ctx, "token:"+token, "team_id").Result()
	email := teamMap[teamID]
	go func() {
		sendMail(email, "BD Project Confirmation",
			fmt.Sprintf("Team %s picked Project %s at %s",
				teamID, projectID, now.Format(time.RFC822)))
	}() //sending mail async since it is blocking student

	remaining := fmt.Sprint(res)
	update := map[string]string{"project": projectID, "remaining": remaining}
	jsonMsg, _ := json.Marshal(update)
	hub.send <- jsonMsg

	w.Header().Set("Content-Type", "text/plain")
	fmt.Fprint(w, remaining)
}

func adminStatus(w http.ResponseWriter, r *http.Request) {
	counts := make(map[string]string)
	for i := 1; i <= 4; i++ {
		val, err := rdb.Get(ctx, fmt.Sprintf("project:%d:slots", i)).Result()
		if err != nil {
			val = "?"
		}
		counts[fmt.Sprintf("project_%d", i)] = val
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(counts)
}

func adminPicks(w http.ResponseWriter, r *http.Request) {
	picks, err := rdb.LRange(ctx, "picks:list", 0, -1).Result()
	if err != nil {
		http.Error(w, "failed to get picks", 500)
		return
	}

	type Pick struct {
		TeamID    string `json:"team_id"`
		ProjectID string `json:"project_id"`
		Timestamp string `json:"timestamp"`
		Time      string `json:"time"`
	}

	result := make([]Pick, 0, len(picks))
	loc, _ := time.LoadLocation("Asia/Kolkata")

	for _, pick := range picks {
		parts := strings.Split(pick, "|")
		if len(parts) == 3 {
			ts := parts[2]
			timestamp, _ := strconv.ParseInt(ts, 10, 64)
			formattedTime := time.Unix(timestamp, 0).In(loc).Format("Jan 02, 03:04:05 PM")

			result = append(result, Pick{
				TeamID:    parts[0],
				ProjectID: parts[1],
				Timestamp: ts,
				Time:      formattedTime,
			})
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func adminPage(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "static/admin.html")
}

func tokenStatus(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.URL.Path, "/api/token/")
	token = strings.TrimSuffix(token, "/status")

	used, _ := rdb.HGet(ctx, "token:"+token, "used").Result()
	teamID, err := rdb.HGet(ctx, "token:"+token, "team_id").Result()
	if err != nil {
		http.Error(w, "invalid token", 404)
		return
	}

	pickedProject, _ := rdb.Get(ctx, "team:"+teamID+":picked").Result()

	response := map[string]interface{}{
		"used":           used == "1",
		"already_picked": pickedProject != "" && pickedProject != "NONE",
		"picked_project": pickedProject,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func adminReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}

	iter := rdb.Scan(ctx, 0, "token:*", 0).Iterator()
	for iter.Next(ctx) {
		rdb.HSet(ctx, iter.Val(), "used", 0)
	}

	iter2 := rdb.Scan(ctx, 0, "team:*:picked", 0).Iterator()
	for iter2.Next(ctx) {
		rdb.Set(ctx, iter2.Val(), "NONE", 0)
	}

	if err := iter.Err(); err != nil || iter2.Err() != nil {
		http.Error(w, "reset failed", 500)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write([]byte(`{"status":"ok","message":"All tokens reset and picks cleared"}`))
}

func adminToggleSelection(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}

	current, _ := rdb.Get(ctx, "selection:enabled").Result()
	newState := current != "1"

	if newState {
		rdb.Set(ctx, "selection:enabled", "1", 0)
	} else {
		rdb.Set(ctx, "selection:enabled", "0", 0)
	}

	log.Printf("Selection toggled to: %v", newState)

	update := map[string]interface{}{
		"type":    "selection_status",
		"enabled": newState,
	}
	jsonMsg, _ := json.Marshal(update)
	hub.send <- jsonMsg

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"enabled": newState,
	})
}

func getSelectionStatus(w http.ResponseWriter, r *http.Request) {
	enabled, _ := rdb.Get(ctx, "selection:enabled").Result()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"enabled": enabled == "1",
	})
}


func main() {
	loadConfig()
	loadTeams()
	connectRedis()
	loadSelectionState()
	loadLua()
	go runHub()

	http.HandleFunc("/student/", studentPage)
	http.HandleFunc("/api/pick/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			pickHandler(w, r)
		} else {
			http.Error(w, "method not allowed", 405)
		}
	})
	http.HandleFunc("/api/admin/status", adminStatus)
	http.HandleFunc("/api/admin/picks", adminPicks)
	http.HandleFunc("/api/token/", tokenStatus)
	http.HandleFunc("/admin", adminPage)
	http.HandleFunc("/ws", wsHandler)
	http.HandleFunc("/api/admin/reset", adminReset)
	http.HandleFunc("/api/admin/toggle", adminToggleSelection)
	http.HandleFunc("/api/selection/status", getSelectionStatus)

	log.Println("server running on 127.0.0.1:8080")
	log.Fatal(http.ListenAndServe("127.0.0.1:8080", nil))
}
