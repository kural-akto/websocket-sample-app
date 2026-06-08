package main

import (
	"sync"
	"time"

	"github.com/google/uuid"
)

type Client struct {
	mu       sync.RWMutex
	hub      *Hub
	conn     Conn
	userID   string
	username string
	session  string
	rooms    map[string]bool
	send     chan []byte
}

type Conn interface {
	ReadJSON(v any) error
	WriteJSON(v any) error
	Close() error
}

type Hub struct {
	mu         sync.RWMutex
	clients    map[*Client]bool
	rooms      map[string]map[*Client]bool
	muted      map[string]map[string]bool
	history    []Event
	maxHist    int
	broadcast  chan roomEvent
	register   chan *Client
	unregister chan *Client
}

type roomEvent struct {
	roomID string
	data   []byte
}

func NewHub(maxHistory int) *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		rooms:      make(map[string]map[*Client]bool),
		muted:      make(map[string]map[string]bool),
		history:    make([]Event, 0),
		maxHist:    maxHistory,
		broadcast:  make(chan roomEvent, 256),
		register:   make(chan *Client),
		unregister: make(chan *Client),
	}
}

func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client] = true
			h.mu.Unlock()

			client.sendEvent(newEvent(EventConnect, client.userRef(), connectPayload{
				SessionID:  client.session,
				Rooms:      client.roomList(),
				ServerTime: time.Now().UTC(),
			}))

		case client := <-h.unregister:
			h.handleDisconnect(client, "connection_closed")

		case re := <-h.broadcast:
			h.mu.RLock()
			room := h.rooms[re.roomID]
			targets := make([]*Client, 0, len(room))
			for client := range room {
				targets = append(targets, client)
			}
			h.mu.RUnlock()

			var stale []*Client
			for _, client := range targets {
				select {
				case client.send <- re.data:
				default:
					stale = append(stale, client)
				}
			}
			if len(stale) > 0 {
				h.mu.Lock()
				for _, client := range stale {
					if _, ok := h.clients[client]; ok {
						close(client.send)
						delete(h.clients, client)
						for roomID := range client.rooms {
							h.removeFromRoomLocked(client, roomID)
						}
					}
				}
				h.mu.Unlock()
			}
		}
	}
}

func (h *Hub) JoinRoom(client *Client, roomID string) {
	if roomID == "" {
		roomID = "general"
	}

	h.mu.Lock()
	if client.inRoom(roomID) {
		h.mu.Unlock()
		return
	}
	client.mu.Lock()
	client.rooms[roomID] = true
	client.mu.Unlock()
	if h.rooms[roomID] == nil {
		h.rooms[roomID] = make(map[*Client]bool)
	}
	h.rooms[roomID][client] = true
	count := len(h.rooms[roomID])
	ev := newEvent(EventJoinRoom, client.userRef(), joinRoomPayload{
		RoomID:      roomID,
		MemberCount: count,
	})
	h.appendHistoryLocked(ev)
	h.mu.Unlock()

	h.publishRoom(roomID, ev)
}

func (h *Hub) handleDisconnect(client *Client, reason string) {
	rooms := client.roomList()
	user := client.userRef()

	h.mu.Lock()
	registered := false
	if _, ok := h.clients[client]; ok {
		registered = true
		delete(h.clients, client)
		for _, roomID := range rooms {
			h.removeFromRoomLocked(client, roomID)
		}
	}
	h.mu.Unlock()

	if !registered {
		return
	}

	for _, roomID := range rooms {
		h.broadcastDisconnect(user, client.session, roomID, reason)
	}

	close(client.send)
}

// DisconnectAllRooms handles client-initiated disconnect (graceful).
func (h *Hub) DisconnectAllRooms(client *Client, reason string) {
	if reason == "" {
		reason = "client_disconnect"
	}
	rooms := client.roomList()
	user := client.userRef()

	for _, roomID := range rooms {
		h.mu.Lock()
		if client.inRoom(roomID) {
			h.removeFromRoomLocked(client, roomID)
		}
		h.mu.Unlock()
		h.broadcastDisconnect(user, client.session, roomID, reason)
	}

	ack := newEvent(EventDisconnected, user, disconnectedPayload{
		Reason:    reason,
		RoomID:    "",
		SessionID: client.session,
	})
	h.appendHistory(ack)
	client.sendEvent(ack)
}

func (h *Hub) broadcastDisconnect(user *UserRef, sessionID, roomID, reason string) {
	count := h.roomCount(roomID)

	disc := newEvent(EventDisconnected, user, disconnectedPayload{
		Reason:      reason,
		RoomID:      roomID,
		SessionID:   sessionID,
		MemberCount: count,
	})
	h.appendHistory(disc)
	h.publishRoom(roomID, disc)

	leave := newEvent(EventLeave, user, leavePayload{
		RoomID:      roomID,
		MemberCount: count,
	})
	h.appendHistory(leave)
	h.publishRoom(roomID, leave)
}

func (h *Hub) LeaveRoom(client *Client, roomID string) {
	if roomID == "" {
		roomID = "general"
	}

	h.mu.Lock()
	if !client.inRoom(roomID) {
		h.mu.Unlock()
		client.sendError("leave: not in room")
		return
	}
	h.removeFromRoomLocked(client, roomID)
	count := len(h.rooms[roomID])
	h.mu.Unlock()

	ev := newEvent(EventLeave, client.userRef(), leavePayload{
		RoomID:      roomID,
		MemberCount: count,
	})
	h.appendHistory(ev)
	// Leaver is already removed from the room map, so ack them directly.
	client.sendEvent(ev)
	h.publishRoom(roomID, ev)
}

func (h *Hub) removeFromRoomLocked(client *Client, roomID string) {
	client.mu.Lock()
	delete(client.rooms, roomID)
	client.mu.Unlock()
	if members, ok := h.rooms[roomID]; ok {
		delete(members, client)
		if len(members) == 0 {
			delete(h.rooms, roomID)
			delete(h.muted, roomID)
		}
	}
}

func (h *Hub) PublishMessage(client *Client, roomID, text string) error {
	if roomID == "" {
		roomID = "general"
	}
	if client.userID == "" {
		return errNotAuthenticated
	}
	if !client.inRoom(roomID) {
		return errNotInRoom
	}
	if h.isMuted(roomID, client.userID) {
		return errMuted
	}

	ev := newEvent(EventMessage, client.userRef(), messagePayload{
		RoomID:    roomID,
		MessageID: uuid.NewString(),
		Text:      text,
	})
	h.appendHistory(ev)
	h.publishRoom(roomID, ev)
	return nil
}

func (h *Hub) SetMuted(actor *Client, roomID, targetUserID string, muted bool) error {
	if roomID == "" {
		roomID = "general"
	}
	if actor.userID == "" {
		return errNotAuthenticated
	}
	if targetUserID == "" {
		return errInvalidTarget
	}
	if !actor.inRoom(roomID) {
		return errNotInRoom
	}

	h.mu.Lock()
	if h.muted[roomID] == nil {
		h.muted[roomID] = make(map[string]bool)
	}
	if muted {
		h.muted[roomID][targetUserID] = true
	} else {
		delete(h.muted[roomID], targetUserID)
	}
	h.mu.Unlock()

	eventType := EventUnmute
	if muted {
		eventType = EventMute
	}
	ev := newEvent(eventType, actor.userRef(), mutePayload{
		RoomID:       roomID,
		TargetUserID: targetUserID,
		Muted:        muted,
	})
	h.appendHistory(ev)
	h.publishRoom(roomID, ev)
	return nil
}

func (h *Hub) isMuted(roomID, userID string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if roomMutes, ok := h.muted[roomID]; ok {
		return roomMutes[userID]
	}
	return false
}

func (h *Hub) roomCount(roomID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms[roomID])
}

func (h *Hub) emitRoom(eventType string, client *Client, roomID string, payload any) {
	ev := newEvent(eventType, client.userRef(), payload)
	h.appendHistory(ev)
	h.publishRoom(roomID, ev)
}

func (h *Hub) appendHistory(ev Event) {
	h.mu.Lock()
	h.appendHistoryLocked(ev)
	h.mu.Unlock()
}

func (h *Hub) appendHistoryLocked(ev Event) {
	h.history = append(h.history, ev)
	if len(h.history) > h.maxHist {
		h.history = h.history[len(h.history)-h.maxHist:]
	}
}

func (h *Hub) publishRoom(roomID string, ev Event) {
	data, err := marshalEvent(ev)
	if err != nil {
		return
	}
	h.broadcast <- roomEvent{roomID: roomID, data: data}
}

func (h *Hub) History() []Event {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]Event, len(h.history))
	copy(out, h.history)
	return out
}

func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

func (c *Client) setIdentity(userID, username string) {
	c.mu.Lock()
	c.userID = userID
	c.username = username
	c.mu.Unlock()
}

func (c *Client) roomList() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.rooms))
	for id := range c.rooms {
		out = append(out, id)
	}
	return out
}

func (c *Client) inRoom(roomID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.rooms[roomID]
}

func (c *Client) userRef() *UserRef {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.userID == "" && c.username == "" {
		return nil
	}
	return &UserRef{ID: c.userID, Username: c.username}
}

func (c *Client) sendEvent(ev Event) {
	data, err := marshalEvent(ev)
	if err != nil {
		return
	}
	select {
	case c.send <- data:
	default:
	}
}

func (c *Client) sendError(msg string) {
	c.sendEvent(newEvent("error", c.userRef(), map[string]string{"message": msg}))
}

var (
	errNotAuthenticated = &hubError{"authentication required: Authorization header, token, or userId+username in message"}
	errNotInRoom        = &hubError{"not in room — send join_room first"}
	errMuted            = &hubError{"you are muted in this room"}
	errInvalidTarget    = &hubError{"targetUserId is required"}
)

type hubError struct{ msg string }

func (e *hubError) Error() string { return e.msg }
