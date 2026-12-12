package model

import "time"

type Job struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	Payload   string    `json:"payload"`
	Retries   int       `json:"retries"`
	CreatedAt time.Time `json:"created_at"`
}
