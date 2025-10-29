package main

import (
	"context"
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

func randToken(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rdb := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:6379",
	})
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		panic(fmt.Sprintf("Redis connection failed: %v", err))
	}

	f, err := os.Open("teams.csv")
	if err != nil {
		panic(err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.Read() 
	fmt.Printf("team_id,email,link\n")
	for {
		rec, err := r.Read()
		if err != nil {
			break
		}
		team := strings.TrimSpace(rec[0])
		email := strings.TrimSpace(rec[1])
		token := randToken(8) 

		key := "token:" + token
		if err := rdb.HSet(ctx, key, "team_id", team, "used", 0).Err(); err != nil {
			fmt.Fprintf(os.Stderr, "Error setting key %s: %v\n", key, err)
			continue
		}

		fmt.Printf("Team_%s,%s,%s/student/%s\n",
			team, email, "https://bdproject.hopto.org", token)
	}
}
