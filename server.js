const express = require('express');
const compression = require('compression'); // Shrinks files for faster load times
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);

// Explicitly configure CORS for Socket.io to prevent cloud proxy blocking
const io = new Server(server, {
    cors: {
        origin: "*", 
        methods: ["GET", "POST"]
    }
});

// Enable gzip compression
app.use(compression());

// Serve static files and cache them for 7 days to speed up slow networks
app.use(express.static(path.join(__dirname), { maxAge: '7d' }));

// In-memory room store: roomPasskey -> { maxUsers, participants: Map }
const rooms = new Map();

io.on('connection', (socket) => {
    console.log(`[+] User connected: ${socket.id}`);

    // 1. Host creates a new room
    socket.on('create-room', ({ passkey, maxUsers }, callback) => {
        if (rooms.has(passkey)) {
            return callback({ success: false, message: 'Passkey collision. Please try again.' });
        }

        rooms.set(passkey, {
            maxUsers: parseInt(maxUsers, 10),
            participants: new Map([[socket.id, { isHost: true }]])
        });

        socket.join(passkey);
        socket.roomPasskey = passkey;

        console.log(`[Room] ${passkey} created by ${socket.id}`);
        callback({ success: true, passkey });
    });

    // 2. Joiner enters an existing room
    socket.on('join-room', ({ passkey }, callback) => {
        const room = rooms.get(passkey);

        // Clearer error if the joiner tries to connect before the host enters
        if (!room) return callback({ success: false, message: 'Host has not entered the room yet, or passkey is invalid.' });
        if (room.participants.size >= room.maxUsers) return callback({ success: false, message: 'Session is full.' });

        // Get list of existing users to return to the joiner
        const existingUsers = Array.from(room.participants.keys());

        // Add user to room
        room.participants.set(socket.id, { isHost: false });
        socket.join(passkey);
        socket.roomPasskey = passkey;

        console.log(`[Room] ${socket.id} joined ${passkey}`);
        callback({ success: true, existingUsers });
    });

    // 3. WebRTC Signaling Exchanges
    socket.on('webrtc-offer', ({ targetSocketId, offer }) => {
        socket.to(targetSocketId).emit('webrtc-offer', { callerSocketId: socket.id, offer });
    });

    socket.on('webrtc-answer', ({ targetSocketId, answer }) => {
        socket.to(targetSocketId).emit('webrtc-answer', { responderSocketId: socket.id, answer });
    });

    socket.on('webrtc-ice-candidate', ({ targetSocketId, candidate }) => {
        socket.to(targetSocketId).emit('webrtc-ice-candidate', { senderSocketId: socket.id, candidate });
    });

    // 4. Handle Disconnection
    const handleLeave = () => {
        const passkey = socket.roomPasskey;
        if (!passkey || !rooms.has(passkey)) return;

        const room = rooms.get(passkey);
        room.participants.delete(socket.id);
        
        socket.to(passkey).emit('user-left', { socketId: socket.id });
        console.log(`[Room] ${socket.id} left ${passkey}`);

        // Destroy empty rooms
        if (room.participants.size === 0) {
            rooms.delete(passkey);
            console.log(`[Room] ${passkey} deleted (Empty)`);
        }
    };

    socket.on('leave-room', handleLeave);
    socket.on('disconnect', handleLeave);
});

// Using dynamic port for Render deployment
const PORT = process.env.PORT || 5000;
server.listen(PORT, () => {
    console.log(`\n=========================================`);
    console.log(`🚀 Server running on port ${PORT}`);
    console.log(`=========================================\n`);
});