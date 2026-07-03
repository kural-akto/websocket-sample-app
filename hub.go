package main

import (
	"log"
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
		log.Printf("CLIENT CONNECTED session=%s total_clients=%d", client.session, len(h.clients))

		client.sendEvent(newEvent(EventConnect, client.userRef(), connectPayload{
			SessionID:  client.session,
			Rooms:      client.roomList(),
			ServerTime: time.Now().UTC(),
		}))

	case client := <-h.unregister:
		rooms := client.roomList()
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

		if registered {
			log.Printf("CLIENT DISCONNECTED session=%s user=%s rooms=%v total_clients=%d", client.session, client.username, rooms, len(h.clients))
			h.handleDisconnect(client, "connection_closed")
		}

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

func (h *Hub) joinRoomSilent(client *Client, roomID string) {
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
	h.mu.Unlock()

	log.Printf("JOIN_ROOM_SILENT session=%s user=%s room=%s", client.session, client.username, roomID)
}

func (h *Hub) JoinRoom(client *Client, roomID, requestID string) {
	if roomID == "" {
		roomID = "general"
	}

	h.mu.Lock()
	if client.inRoom(roomID) {
		h.mu.Unlock()
		log.Printf("[%s] user=%s already in room=%s, ignoring join_room", client.session, client.username, roomID)
		client.sendErrorWithRequestID("event_ignored: already in room "+roomID, requestID)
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
	ev := newEventWithRequestID(EventJoinRoom, client.userRef(), requestID, joinRoomPayload{
		RoomID:      roomID,
		MemberCount: count,
	})
	h.appendHistoryLocked(ev)
	h.mu.Unlock()

	log.Printf("JOIN_ROOM session=%s user=%s room=%s memberCount=%d requestId=%s", client.session, client.username, roomID, count, requestID)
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

func (h *Hub) LeaveRoom(client *Client, roomID, requestID string) {
	if roomID == "" {
		roomID = "general"
	}

	h.mu.Lock()
	if !client.inRoom(roomID) {
		h.mu.Unlock()
		log.Printf("ERROR session=%s user=%s: leave room=%s not joined", client.session, client.username, roomID)
		client.sendErrorWithRequestID("leave: not in room", requestID)
		return
	}
	h.removeFromRoomLocked(client, roomID)
	count := len(h.rooms[roomID])
	h.mu.Unlock()

	ev := newEventWithRequestID(EventLeave, client.userRef(), requestID, leavePayload{
		RoomID:      roomID,
		MemberCount: count,
	})
	h.appendHistory(ev)
	log.Printf("LEAVE_ROOM session=%s user=%s room=%s memberCount=%d requestId=%s", client.session, client.username, roomID, count, requestID)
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

func (h *Hub) PublishMessage(client *Client, roomID, text, requestID string) error {
	if roomID == "" {
		roomID = "general"
	}
	if client.userID == "" {
		log.Printf("ERROR session=%s: publish message without auth", client.session)
		return errNotAuthenticated
	}
	if !client.inRoom(roomID) {
		log.Printf("ERROR session=%s user=%s: publish message to room=%s not joined", client.session, client.username, roomID)
		return errNotInRoom
	}
	if h.isMuted(roomID, client.userID) {
		log.Printf("MUTED session=%s user=%s room=%s", client.session, client.username, roomID)
		return errMuted
	}

	ev := newEventWithRequestID(EventMessage, client.userRef(), requestID, messagePayload{
		RoomID:    roomID,
		MessageID: uuid.NewString(),
		Text:      text,
	})
	h.appendHistory(ev)
	log.Printf("PUBLISH_MESSAGE session=%s user=%s room=%s msglen=%d requestId=%s", client.session, client.username, roomID, len(text), requestID)
	h.publishRoom(roomID, ev)
	return nil
}

func (h *Hub) SetMuted(actor *Client, roomID, targetUserID, requestID string, muted bool) error {
	if roomID == "" {
		roomID = "general"
	}
	if actor.userID == "" {
		log.Printf("ERROR: SetMuted session=%s actor not authenticated", actor.session)
		return errNotAuthenticated
	}
	if targetUserID == "" {
		return errInvalidTarget
	}
	if !actor.inRoom(roomID) {
		log.Printf("ERROR session=%s user=%s: mute in room=%s not joined", actor.session, actor.username, roomID)
		return errNotInRoom
	}

	h.mu.Lock()
	if h.muted[roomID] == nil {
		h.muted[roomID] = make(map[string]bool)
	}
	isMuted := h.muted[roomID][targetUserID]
	newMuteState := muted

	if isMuted == newMuteState {
		h.mu.Unlock()
		state := "muted"
		if !muted {
			state = "unmuted"
		}
		log.Printf("[%s] user=%s mute target=%s already %s, ignoring", actor.session, actor.username, targetUserID, state)
		msg := "event_ignored: target already " + state
		actor.sendErrorWithRequestID(msg, requestID)
		return nil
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
	ev := newEventWithRequestID(eventType, actor.userRef(), requestID, mutePayload{
		RoomID:       roomID,
		TargetUserID: targetUserID,
		Muted:        muted,
	})
	h.appendHistory(ev)
	log.Printf("MUTE_STATE session=%s user=%s target=%s muted=%v room=%s requestId=%s", actor.session, actor.username, targetUserID, muted, roomID, requestID)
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
		log.Printf("ERROR: marshal event type=%s: %v", ev.Type, err)
		return
	}
	user := "unknown"
	if ev.User != nil {
		user = ev.User.Username
	}
	log.Printf("BROADCAST room=%s event=%s user=%s", roomID, ev.Type, user)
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

var (
	errNotAuthenticated = &hubError{"authentication required: Authorization header, token, or userId+username in message"}
	errNotInRoom        = &hubError{"not in room — send join_room first"}
	errMuted            = &hubError{"you are muted in this room"}
	errInvalidTarget    = &hubError{"targetUserId is required"}
)

type hubError struct{ msg string }

func (e *hubError) Error() string { return e.msg }
