package com.example.reactivewebfluxdemo.handler;

import com.example.reactivewebfluxdemo.service.ChatService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Mono;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * WebSocket handler for real-time chat functionality.
 *
 * This handler demonstrates:
 * - Bidirectional WebSocket communication
 * - JSON message handling
 * - User session management
 * - Real-time message broadcasting
 * - Reactive WebSocket streams
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ChatWebSocketHandler implements WebSocketHandler {

    private final ChatService chatService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    // Track active WebSocket sessions
    private final ConcurrentMap<String, WebSocketSession> sessions = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        String sessionId = session.getId();

        // Add session to tracking
        sessions.put(sessionId, session);

        // Handle incoming messages
        Mono<Void> input = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .flatMap(message -> handleIncomingMessage(session, message))
                .doOnError(error -> log.error("Error handling message in session {}: {}", sessionId, error.getMessage()))
                .doFinally(signal -> {
                    // Clean up session
                    sessions.remove(sessionId);
                    log.info("WebSocket session {} ended", sessionId);
                })
                .then();

        // Handle outgoing messages (global chat stream)
        Mono<Void> output = session.send(
                chatService.getGlobalMessageStream()
                        .map(message -> {
                            try {
                                return objectMapper.writeValueAsString(message);
                            } catch (JsonProcessingException e) {
                                log.error("Error serializing message: {}", e.getMessage());
                                return "{\"error\":\"Serialization failed\"}";
                            }
                        })
                        .map(session::textMessage)
                        .doOnSubscribe(sub -> log.info("Client {} subscribed to chat stream", sessionId))
                        .doOnCancel(() -> log.info("Client {} unsubscribed from chat stream", sessionId))
        );

        // Combine input and output handling
        return Mono.zip(input, output).then();
    }

    /**
     * Handle incoming WebSocket messages from clients.
     */
    private Mono<Void> handleIncomingMessage(WebSocketSession session, String message) {
        try {
            // Parse incoming message
            ChatMessageRequest messageRequest = objectMapper.readValue(message, ChatMessageRequest.class);

            String sessionId = session.getId();

            switch (messageRequest.getType()) {
                case "join":
                    return handleJoinMessage(session, messageRequest);

                case "leave":
                    return handleLeaveMessage(session, messageRequest);

                case "message":
                    return handleChatMessage(session, messageRequest);

                case "presence":
                    return handlePresenceMessage(session, messageRequest);

                default:
                    log.warn("Unknown message type: {} from session {}", messageRequest.getType(), sessionId);
                    return Mono.empty();
            }

        } catch (JsonProcessingException e) {
            log.error("Error parsing message: {} - {}", message, e.getMessage());
            return sendErrorMessage(session, "Invalid message format");
        }
    }

    /**
     * Handle user joining the chat.
     */
    private Mono<Void> handleJoinMessage(WebSocketSession session, ChatMessageRequest request) {
        String username = request.getUsername();
        String roomId = request.getRoomId();

        if (roomId != null && !roomId.isEmpty()) {
            chatService.joinRoom(roomId, username);
        }

        chatService.updateUserPresence(username, "online");

        ChatService.ChatMessage joinMessage = new ChatService.ChatMessage();
        joinMessage.setType("system");
        joinMessage.setUsername("System");
        joinMessage.setContent(username + " joined the chat");

        chatService.sendGlobalMessage(joinMessage);

        log.info("User {} joined chat from session {}", username, session.getId());
        return Mono.empty();
    }

    /**
     * Handle user leaving the chat.
     */
    private Mono<Void> handleLeaveMessage(WebSocketSession session, ChatMessageRequest request) {
        String username = request.getUsername();
        String roomId = request.getRoomId();

        if (roomId != null && !roomId.isEmpty()) {
            chatService.leaveRoom(roomId, username);
        }

        chatService.updateUserPresence(username, "offline");

        ChatService.ChatMessage leaveMessage = new ChatService.ChatMessage();
        leaveMessage.setType("system");
        leaveMessage.setUsername("System");
        leaveMessage.setContent(username + " left the chat");

        chatService.sendGlobalMessage(leaveMessage);

        log.info("User {} left chat from session {}", username, session.getId());
        return Mono.empty();
    }

    /**
     * Handle regular chat messages.
     */
    private Mono<Void> handleChatMessage(WebSocketSession session, ChatMessageRequest request) {
        String username = request.getUsername();
        String content = request.getContent();
        String roomId = request.getRoomId();

        ChatService.ChatMessage chatMessage = new ChatService.ChatMessage();
        chatMessage.setUsername(username);
        chatMessage.setContent(content);
        chatMessage.setRoomId(roomId);

        if (roomId != null && !roomId.isEmpty()) {
            chatService.sendRoomMessage(roomId, chatMessage);
        } else {
            chatService.sendGlobalMessage(chatMessage);
        }

        log.info("Chat message from {}: {}", username, content);
        return Mono.empty();
    }

    /**
     * Handle presence updates.
     */
    private Mono<Void> handlePresenceMessage(WebSocketSession session, ChatMessageRequest request) {
        String username = request.getUsername();
        String status = request.getContent(); // "online", "offline", "away"

        chatService.updateUserPresence(username, status);

        log.info("Presence update from {}: {}", username, status);
        return Mono.empty();
    }

    /**
     * Send error message back to client.
     */
    private Mono<Void> sendErrorMessage(WebSocketSession session, String errorMessage) {
        try {
            ChatService.ChatMessage error = new ChatService.ChatMessage();
            error.setType("error");
            error.setUsername("System");
            error.setContent(errorMessage);

            String errorJson = objectMapper.writeValueAsString(error);
            return session.send(Mono.just(session.textMessage(errorJson)));
        } catch (JsonProcessingException e) {
            log.error("Error creating error message: {}", e.getMessage());
            return Mono.empty();
        }
    }

    /**
     * Get count of active sessions.
     */
    public int getActiveSessionCount() {
        return sessions.size();
    }

    /**
     * DTO for incoming WebSocket messages.
     */
    public static class ChatMessageRequest {
        private String type; // join, leave, message, presence
        private String username;
        private String content;
        private String roomId;

        // Getters and setters
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getContent() { return content; }
        public void setContent(String content) { this.content = content; }
        public String getRoomId() { return roomId; }
        public void setRoomId(String roomId) { this.roomId = roomId; }
    }
}
