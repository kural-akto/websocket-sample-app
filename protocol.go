package main

import (
	"encoding/json"
	"time"
)

// Event types (dashboard / demo).
const (
	EventConnect      = "connect"
	EventDisconnect   = "disconnect"   // client → server (graceful)
	EventDisconnected = "disconnected" // server → clients
	EventJoinRoom     = "join_room"
	EventLeave        = "leave"
	EventMessage      = "message"
	EventMute         = "mute"
	EventUnmute       = "unmute"
)

// Client → server payloads (token OR userId+username).
type joinRoomIn struct {
	RoomID   string `json:"roomId"`
	Token    string `json:"token"`
	UserID   string `json:"userId"`
	Username string `json:"username"`
}

type leaveIn struct {
	RoomID string `json:"roomId"`
}

type messageIn struct {
	Token    string `json:"token"`
	UserID   string `json:"userId"`
	Username string `json:"username"`
	RoomID   string `json:"roomId"`
	Text     string `json:"text"`
}

type muteIn struct {
	Token        string `json:"token"`
	UserID       string `json:"userId"`
	Username     string `json:"username"`
	RoomID       string `json:"roomId"`
	TargetUserID string `json:"targetUserId"`
}

type unmuteIn = muteIn

// Server → client payloads.
type connectPayload struct {
	SessionID string   `json:"sessionId"`
	Rooms     []string `json:"rooms"`
	ServerTime time.Time `json:"serverTime"`
}

type disconnectIn struct {
	Reason string `json:"reason"`
}

type disconnectedPayload struct {
	Reason      string `json:"reason"`
	RoomID      string `json:"roomId"`
	SessionID   string `json:"sessionId,omitempty"`
	MemberCount int    `json:"memberCount"`
}

type joinRoomPayload struct {
	RoomID      string `json:"roomId"`
	MemberCount int    `json:"memberCount"`
}

type leavePayload struct {
	RoomID      string `json:"roomId"`
	MemberCount int    `json:"memberCount"`
}

type messagePayload struct {
	RoomID    string `json:"roomId"`
	MessageID string `json:"messageId"`
	Text      string `json:"text"`
}

type mutePayload struct {
	RoomID       string `json:"roomId"`
	TargetUserID string `json:"targetUserId"`
	Muted        bool   `json:"muted"`
}

type UserRef struct {
	ID       string `json:"id"`
	Username string `json:"username"`
}

type Event struct {
	Type      string          `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	User      *UserRef        `json:"user,omitempty"`
	RequestID string          `json:"requestId,omitempty"`
	Payload   json.RawMessage `json:"payload"`
}

type ClientEvent struct {
	Type      string          `json:"type"`
	RequestID string          `json:"requestId,omitempty"`
	Token     string          `json:"token,omitempty"`
	UserID    string          `json:"userId,omitempty"`
	Username  string          `json:"username,omitempty"`
	User      *UserRef        `json:"user,omitempty"`
	Payload   json.RawMessage `json:"payload"`
}

type identityFields struct {
	Token    string
	UserID   string
	Username string
}

func newEvent(eventType string, user *UserRef, payload any) Event {
	raw, _ := json.Marshal(payload)
	return Event{
		Type:      eventType,
		Timestamp: time.Now().UTC(),
		User:      user,
		Payload:   raw,
	}
}

func newEventWithRequestID(eventType string, user *UserRef, requestID string, payload any) Event {
	raw, _ := json.Marshal(payload)
	return Event{
		Type:      eventType,
		Timestamp: time.Now().UTC(),
		User:      user,
		RequestID: requestID,
		Payload:   raw,
	}
}

func marshalEvent(ev Event) ([]byte, error) {
	return json.Marshal(ev)
}
