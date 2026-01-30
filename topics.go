package main

import (
	"database/sql"
	"fmt"
	"log"

	"github.com/nats-io/nats.go"
)

type Topic struct {
	Subject string
	Handler nats.MsgHandler
}

func RulesTopic(db *sql.DB) Topic {
	return Topic{
		Subject: "rules",
		Handler: func(msg *nats.Msg) {
			query := string(msg.Data)
			fmt.Printf("Executing query: %s\n", query)

			rows, err := db.Query(query)
			if err != nil {
				log.Printf("Query error: %v", err)
				return
			}
			defer rows.Close()

			// Get column names
			columns, err := rows.Columns()
			if err != nil {
				log.Printf("Error getting columns: %v", err)
				return
			}

			// Print column headers
			fmt.Println(columns)

			var count int

			// Iterate through rows and print
			for rows.Next() {
				err := rows.Scan(&count)
				if err != nil {
					log.Printf("Error scanning row: %v", err)
					continue
				}
			}
			fmt.Println(count)
		},
	}
}
