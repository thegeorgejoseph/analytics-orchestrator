package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
	natsClient "github.com/thegeorgejoseph/analytics-orchestrator/pkg/nats"
)

type HNItem struct {
	ID          *int64     `db:"id"`
	Deleted     *int64     `db:"deleted"`
	Type        *string    `db:"type"`
	By          *string    `db:"by"`
	Time        *time.Time `db:"time"`
	Text        *string    `db:"text"`
	Dead        *int64     `db:"dead"`
	Parent      *int64     `db:"parent"`
	Poll        *int64     `db:"poll"`
	Kids        *string    `db:"kids"`
	URL         *string    `db:"url"`
	Score       *int64     `db:"score"`
	Title       *string    `db:"title"`
	Parts       *string    `db:"parts"`
	Descendants *int64     `db:"descendants"`
	Month       *int64     `db:"month"`
	Year        *int64     `db:"year"`
}

func main() {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	rows, err := db.Query("select count(*) as Count from 'data/parquet/**/*.parquet';")
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()
	var count int
	for rows.Next() {
		rows.Scan(&count)
	}
	fmt.Println("Count:", count)

	// Initialize NATS client
	client, err := natsClient.NewClient("")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Stop()

	// Subscribe to rules topic
	rulesTopic := RulesTopic(db)
	err = client.Subscribe(rulesTopic.Subject, rulesTopic.Handler)
	if err != nil {
		log.Fatal(err)
	}

	// Setup graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	log.Println("Listening for rules... Press Ctrl+C to exit")

	// Wait for shutdown signal
	<-sigChan
	log.Println("Received shutdown signal")
}
