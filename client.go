package main

import (
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
	maxMessageSize = 8192
)

type wsConn struct {
	*websocket.Conn
}

func (c *wsConn) ReadJSON(v any) error {
	return c.Conn.ReadJSON(v)
}

func (c *wsConn) WriteJSON(v any) error {
	return c.Conn.WriteJSON(v)
}

func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	if wc, ok := c.conn.(*wsConn); ok {
		wc.SetReadLimit(maxMessageSize)
		wc.SetReadDeadline(time.Now().Add(pongWait))
		wc.SetPongHandler(func(string) error {
			wc.SetReadDeadline(time.Now().Add(pongWait))
			return nil
		})
	}

	for {
		var incoming ClientEvent
		if err := c.conn.ReadJSON(&incoming); err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("websocket read: %v", err)
			}
			break
		}
		c.handleClientEvent(incoming)
	}
}

func (c *Client) authenticate(token string) error {
	token = strings.TrimSpace(token)
	if token == "" {
		return errNotAuthenticated
	}
	claims, err := parseToken(token)
	if err != nil {
		return err
	}
	userID := claims.UserID
	if userID == "" {
		userID = claims.Subject
	}
	if userID == "" {
		userID = claims.Username
	}
	c.setIdentity(userID, claims.Username)
	return nil
}

func mergeIdentity(ev ClientEvent, payload identityFields) identityFields {
	userID := firstNonEmpty(ev.UserID, payload.UserID)
	username := firstNonEmpty(ev.Username, payload.Username)

	// Support "user" object at top level: {"user": {"id": "...", "username": "..."}}
	if ev.User != nil {
		userID = firstNonEmpty(userID, ev.User.ID)
		username = firstNonEmpty(username, ev.User.Username)
	}

	return identityFields{
		Token:    firstNonEmpty(ev.Token, payload.Token),
		UserID:   userID,
		Username: username,
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

// resolveIdentity: JWT token OR userId+username OR identity from connect header.
func (c *Client) resolveIdentity(id identityFields) error {
	if id.Token != "" {
		return c.authenticate(id.Token)
	}
	userID := strings.TrimSpace(id.UserID)
	username := strings.TrimSpace(id.Username)
	if userID != "" && username != "" {
		c.setIdentity(userID, username)
		return nil
	}
	c.mu.RLock()
	known := c.userID != "" && c.username != ""
	c.mu.RUnlock()
	if known {
		return nil
	}
	return errNotAuthenticated
}

func (c *Client) handleClientEvent(ev ClientEvent) {
	evType := strings.TrimSpace(ev.Type)
	log.Printf("[%s] event=%s payload=%s", c.session, evType, string(ev.Payload))

	switch evType {
	case EventJoinRoom:
		var in joinRoomIn
		if err := json.Unmarshal(ev.Payload, &in); err != nil {
			log.Printf("[%s] ERROR: join_room unmarshal: %v", c.session, err)
			c.sendErrorWithRequestID("join_room: invalid payload", ev.RequestID)
			return
		}
		if err := c.resolveIdentity(mergeIdentity(ev, identityFields{
			Token: in.Token, UserID: in.UserID, Username: in.Username,
		})); err != nil {
			log.Printf("[%s] ERROR: join_room auth: %v", c.session, err)
			c.sendErrorWithRequestID(err.Error(), ev.RequestID)
			return
		}
		roomID := strings.TrimSpace(in.RoomID)
		if roomID == "" {
			roomID = "general"
		}
		log.Printf("[%s] user=%s joining room=%s requestId=%s", c.session, c.username, roomID, ev.RequestID)
		c.hub.JoinRoom(c, roomID, ev.RequestID)

	case EventDisconnect:
		var in disconnectIn
		if ev.Payload != nil {
			_ = json.Unmarshal(ev.Payload, &in)
		}
		reason := strings.TrimSpace(in.Reason)
		if reason == "" {
			reason = "client_disconnect"
		}
		log.Printf("[%s] user=%s disconnecting reason=%s", c.session, c.username, reason)
		c.hub.DisconnectAllRooms(c, reason)

	case EventLeave:
		var in leaveIn
		if err := json.Unmarshal(ev.Payload, &in); err != nil {
			log.Printf("[%s] ERROR: leave unmarshal: %v", c.session, err)
			c.sendErrorWithRequestID("leave: invalid payload", ev.RequestID)
			return
		}
		roomID := strings.TrimSpace(in.RoomID)
		if roomID == "" {
			roomID = "general"
		}
		log.Printf("[%s] user=%s leaving room=%s requestId=%s", c.session, c.username, roomID, ev.RequestID)
		c.hub.LeaveRoom(c, roomID, ev.RequestID)

	case EventMessage:
		var in messageIn
		if err := json.Unmarshal(ev.Payload, &in); err != nil {
			log.Printf("[%s] ERROR: message unmarshal: %v", c.session, err)
			c.sendErrorWithRequestID("message: invalid payload", ev.RequestID)
			return
		}
		if err := c.resolveIdentity(mergeIdentity(ev, identityFields{
			Token: in.Token, UserID: in.UserID, Username: in.Username,
		})); err != nil {
			log.Printf("[%s] ERROR: message auth: %v", c.session, err)
			c.sendErrorWithRequestID(err.Error(), ev.RequestID)
			return
		}
		text := strings.TrimSpace(in.Text)
		if text == "" {
			c.sendErrorWithRequestID("message: text is required", ev.RequestID)
			return
		}
		roomID := strings.TrimSpace(in.RoomID)
		if roomID == "" {
			roomID = "general"
		}
		if !c.inRoom(roomID) {
			c.hub.joinRoomSilent(c, roomID)
		}
		log.Printf("[%s] user=%s message room=%s text=%q requestId=%s", c.session, c.username, roomID, text, ev.RequestID)
		if err := c.hub.PublishMessage(c, roomID, text, ev.RequestID); err != nil {
			log.Printf("[%s] ERROR: publish message: %v", c.session, err)
			c.sendErrorWithRequestID(err.Error(), ev.RequestID)
		}

	case EventMute:
		var in muteIn
		if err := json.Unmarshal(ev.Payload, &in); err != nil {
			log.Printf("[%s] ERROR: mute unmarshal: %v", c.session, err)
			c.sendErrorWithRequestID("mute: invalid payload", ev.RequestID)
			return
		}
		if err := c.resolveIdentity(mergeIdentity(ev, identityFields{
			Token: in.Token, UserID: in.UserID, Username: in.Username,
		})); err != nil {
			log.Printf("[%s] ERROR: mute auth: %v", c.session, err)
			c.sendErrorWithRequestID(err.Error(), ev.RequestID)
			return
		}
		log.Printf("[%s] user=%s muting targetUserID=%s in room=%s requestId=%s", c.session, c.username, strings.TrimSpace(in.TargetUserID), strings.TrimSpace(in.RoomID), ev.RequestID)
		if err := c.hub.SetMuted(c, strings.TrimSpace(in.RoomID), strings.TrimSpace(in.TargetUserID), ev.RequestID, true); err != nil {
			log.Printf("[%s] ERROR: mute: %v", c.session, err)
			c.sendErrorWithRequestID(err.Error(), ev.RequestID)
		}

	case EventUnmute:
		var in unmuteIn
		if err := json.Unmarshal(ev.Payload, &in); err != nil {
			log.Printf("[%s] ERROR: unmute unmarshal: %v", c.session, err)
			c.sendErrorWithRequestID("unmute: invalid payload", ev.RequestID)
			return
		}
		if err := c.resolveIdentity(mergeIdentity(ev, identityFields{
			Token: in.Token, UserID: in.UserID, Username: in.Username,
		})); err != nil {
			log.Printf("[%s] ERROR: unmute auth: %v", c.session, err)
			c.sendErrorWithRequestID(err.Error(), ev.RequestID)
			return
		}
		log.Printf("[%s] user=%s unmuting targetUserID=%s in room=%s requestId=%s", c.session, c.username, strings.TrimSpace(in.TargetUserID), strings.TrimSpace(in.RoomID), ev.RequestID)
		if err := c.hub.SetMuted(c, strings.TrimSpace(in.RoomID), strings.TrimSpace(in.TargetUserID), ev.RequestID, false); err != nil {
			log.Printf("[%s] ERROR: unmute: %v", c.session, err)
			c.sendErrorWithRequestID(err.Error(), ev.RequestID)
		}

	default:
		log.Printf("[%s] ERROR: unknown event type=%s", c.session, evType)
		c.sendErrorWithRequestID("unknown event type: "+evType, ev.RequestID)
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			if wc, okConn := c.conn.(*wsConn); okConn {
				wc.SetWriteDeadline(time.Now().Add(writeWait))
				if !ok {
					wc.WriteMessage(websocket.CloseMessage, []byte{})
					return
				}
				if err := wc.WriteMessage(websocket.TextMessage, message); err != nil {
					return
				}
			}
		case <-ticker.C:
			if wc, ok := c.conn.(*wsConn); ok {
				wc.SetWriteDeadline(time.Now().Add(writeWait))
				if err := wc.WriteMessage(websocket.PingMessage, nil); err != nil {
					return
				}
			}
		}
	}
}

func newClient(hub *Hub, conn Conn, headerToken string) *Client {
	c := &Client{
		hub:     hub,
		conn:    conn,
		session: uuid.NewString(),
		rooms:   make(map[string]bool),
		send:    make(chan []byte, 256),
	}
	if headerToken != "" {
		_ = c.authenticate(headerToken)
	}
	hub.register <- c
	// Do NOT auto-join any room. User must send join_room event.
	return c
}

func (c *Client) sendError(msg string) {
	c.sendEvent(newEvent("error", c.userRef(), map[string]string{"message": msg}))
}

func (c *Client) sendErrorWithRequestID(msg, requestID string) {
	ev := newEventWithRequestID("error", c.userRef(), requestID, map[string]string{"message": msg})
	c.sendEvent(ev)
}
