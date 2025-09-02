package com.example.reactivewebfluxdemo.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.time.LocalDateTime;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Service for managing real-time chat functionality.
 * Used to demonstrate WebSocket communication patterns.
 *
 * This service shows:
 * - Broadcasting messages to multiple subscribers
 * - Room-based chat functionality
 * - User presence management
 * - Reactive message streaming
 */
@Slf4j
@Service
public class ChatService {

    // Sink for broadcasting messages to all subscribers
    private final Sinks.Many<ChatMessage> messageSink = Sinks.many().multicast().onBackpressureBuffer(1000);

    // Room-specific sinks
    private final ConcurrentMap<String, Sinks.Many<ChatMessage>> roomSinks = new ConcurrentHashMap<>();

    // User presence tracking
    private final ConcurrentMap<String, UserPresence> userPresence = new ConcurrentHashMap<>();

    /**
     * Send a message to all connected clients (global chat)
     */
    public void sendGlobalMessage(ChatMessage message) {
        message.setTimestamp(LocalDateTime.now());
        Sinks.EmitResult result = messageSink.tryEmitNext(message);

        if (result.isFailure()) {
            log.warn("Failed to emit global message: {}", result);
        } else {
            log.info("Sent global message from {}: {}", message.getUsername(), message.getContent());
        }
    }

    /**
     * Send a message to a specific chat room
     */
    public void sendRoomMessage(String roomId, ChatMessage message) {
        message.setTimestamp(LocalDateTime.now());
        Sinks.Many<ChatMessage> roomSink = roomSinks.computeIfAbsent(roomId,
                k -> Sinks.many().multicast().onBackpressureBuffer(100));

        Sinks.EmitResult result = roomSink.tryEmitNext(message);

        if (result.isFailure()) {
            log.warn("Failed to emit room message for room {}: {}", roomId, result);
        } else {
            log.info("Sent room message in {} from {}: {}", roomId, message.getUsername(), message.getContent());
        }
    }

    /**
     * Get the global message stream
     */
    public Flux<ChatMessage> getGlobalMessageStream() {
        return messageSink.asFlux()
                .doOnSubscribe(sub -> log.info("Client subscribed to global chat"))
                .doOnCancel(() -> log.info("Client unsubscribed from global chat"));
    }

    /**
     * Get message stream for a specific room
     */
    public Flux<ChatMessage> getRoomMessageStream(String roomId) {
        return roomSinks.computeIfAbsent(roomId,
                k -> Sinks.many().multicast().onBackpressureBuffer(100))
                .asFlux()
                .doOnSubscribe(sub -> log.info("Client subscribed to room: {}", roomId))
                .doOnCancel(() -> log.info("Client unsubscribed from room: {}", roomId));
    }

    /**
     * Update user presence (online/offline)
     */
    public void updateUserPresence(String username, String status) {
        UserPresence presence = userPresence.computeIfAbsent(username,
                k -> new UserPresence(username, LocalDateTime.now()));
        presence.setStatus(status);
        presence.setLastSeen(LocalDateTime.now());

        // Broadcast presence update
        ChatMessage presenceMessage = new ChatMessage();
        presenceMessage.setType("presence");
        presenceMessage.setUsername(username);
        presenceMessage.setContent(status);
        presenceMessage.setTimestamp(LocalDateTime.now());

        messageSink.tryEmitNext(presenceMessage);

        log.info("Updated presence for user {}: {}", username, status);
    }

    /**
     * Get all online users
     */
    public Flux<UserPresence> getOnlineUsers() {
        return Flux.fromIterable(userPresence.values())
                .filter(presence -> "online".equals(presence.getStatus()));
    }

    /**
     * Join a chat room
     */
    public void joinRoom(String roomId, String username) {
        // Send join message to room
        ChatMessage joinMessage = new ChatMessage();
        joinMessage.setType("system");
        joinMessage.setUsername("System");
        joinMessage.setContent(username + " joined the room");
        joinMessage.setTimestamp(LocalDateTime.now());

        sendRoomMessage(roomId, joinMessage);
    }

    /**
     * Leave a chat room
     */
    public void leaveRoom(String roomId, String username) {
        // Send leave message to room
        ChatMessage leaveMessage = new ChatMessage();
        leaveMessage.setType("system");
        leaveMessage.setUsername("System");
        leaveMessage.setContent(username + " left the room");
        leaveMessage.setTimestamp(LocalDateTime.now());

        sendRoomMessage(roomId, leaveMessage);
    }

    /**
     * Get available chat rooms
     */
    public Flux<String> getAvailableRooms() {
        return Flux.fromIterable(roomSinks.keySet());
    }

    /**
     * Create a new chat room
     */
    public void createRoom(String roomId) {
        roomSinks.computeIfAbsent(roomId, k -> Sinks.many().multicast().onBackpressureBuffer(100));
        log.info("Created new chat room: {}", roomId);
    }

    /**
     * DTO for chat messages
     */
    public static class ChatMessage {
        private String id;
        private String type = "message"; // message, system, presence
        private String username;
        private String content;
        private LocalDateTime timestamp;
        private String roomId;

        public ChatMessage() {
            this.id = java.util.UUID.randomUUID().toString();
        }

        public ChatMessage(String username, String content) {
            this();
            this.username = username;
            this.content = content;
        }

        // Getters and setters
        public String getId() { return id; }
        public void setId(String id) { this.id = id; }
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getContent() { return content; }
        public void setContent(String content) { this.content = content; }
        public LocalDateTime getTimestamp() { return timestamp; }
        public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
        public String getRoomId() { return roomId; }
        public void setRoomId(String roomId) { this.roomId = roomId; }

        @Override
        public String toString() {
            return String.format("ChatMessage{id='%s', type='%s', username='%s', content='%s', timestamp=%s}",
                    id, type, username, content, timestamp);
        }
    }

    /**
     * DTO for user presence information
     */
    public static class UserPresence {
        private final String username;
        private String status = "offline";
        private LocalDateTime lastSeen;
        private LocalDateTime joinedAt;

        public UserPresence(String username, LocalDateTime joinedAt) {
            this.username = username;
            this.joinedAt = joinedAt;
            this.lastSeen = joinedAt;
        }

        public String getUsername() { return username; }
        public String getStatus() { return status; }
        public void setStatus(String status) { this.status = status; }
        public LocalDateTime getLastSeen() { return lastSeen; }
        public void setLastSeen(LocalDateTime lastSeen) { this.lastSeen = lastSeen; }
        public LocalDateTime getJoinedAt() { return joinedAt; }

        @Override
        public String toString() {
            return String.format("UserPresence{username='%s', status='%s', lastSeen=%s}",
                    username, status, lastSeen);
        }
    }
}
