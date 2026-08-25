require('dotenv').config();
const express = require('express');
const compression = require('compression');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const mongoose = require('mongoose');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
    cors: { origin: "*", methods: ["GET", "POST"] }
});

app.use(compression());
app.use(express.static(path.join(__dirname), { maxAge: '1h' }));

// ==========================================
// 1. MONGODB CONNECTION & SCHEMAS
// ==========================================
const MONGODB_URI = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/connectlive';

mongoose.connect(MONGODB_URI)
    .then(() => console.log('✅ Connected to MongoDB database'))
    .catch(err => {
        console.error('❌ MongoDB connection error:', err.message);
        process.exit(1);
    });

const userSchema = new mongoose.Schema({
    username: { type: String, required: true, unique: true, lowercase: true, trim: true },
    displayName: { type: String, required: true },
    contacts: [{ type: mongoose.Schema.Types.ObjectId, ref: 'User' }]
}, { timestamps: true });

const User = mongoose.model('User', userSchema);

// ==========================================
// 2. LIVE REAL-TIME EPHEMERAL STATE (In-Memory)
// ==========================================
// socketUserMap: socketId -> { userId, username, status: 'online' | 'busy' }
const socketUserMap = new Map();
// userSocketMap: userIdString -> socketId
const userSocketMap = new Map();
// rooms: passkey -> { maxUsers, participants: Map(socketId -> { isHost }) }
const rooms = new Map();

// Helper: Push full populated contact list with live presence to a user
const pushContactsToUser = async (userId) => {
    try {
        const socketId = userSocketMap.get(userId.toString());
        if (!socketId) return;

        const userDoc = await User.findById(userId).populate('contacts', 'username displayName');
        if (!userDoc) return;

        const contactList = userDoc.contacts.map(contact => {
            const contactSocketId = userSocketMap.get(contact._id.toString());
            const liveState = contactSocketId ? socketUserMap.get(contactSocketId) : null;

            return {
                id: contact._id.toString(),
                username: contact.displayName || contact.username,
                status: liveState ? liveState.status : 'offline',
                socketId: contactSocketId || null
            };
        });

        io.to(socketId).emit('contacts:update', contactList);
    } catch (err) {
        console.error('Error pushing contacts:', err.message);
    }
};

// Helper: Notify all online friends when someone's online/offline/busy status changes
const notifyFriendsOfStatusChange = async (userId) => {
    try {
        const userDoc = await User.findById(userId);
        if (!userDoc) return;

        // Push update to everyone who has this user in their contacts
        for (const contactId of userDoc.contacts) {
            pushContactsToUser(contactId);
        }
    } catch (err) {
        console.error('Error notifying friends:', err.message);
    }
};

// ==========================================
// 3. SOCKET.IO EVENT HANDLERS
// ==========================================
io.on('connection', (socket) => {
    console.log(`[+] Client connected: ${socket.id}`);

    // --- 1. USER AUTH & PERSISTENCE ---
    socket.on('user:register', async ({ username }, callback) => {
        try {
            const trimmed = (username || '').trim();
            if (!trimmed) return callback({ success: false, message: 'Username cannot be empty.' });

            const usernameKey = trimmed.toLowerCase();

            // Find or create user in MongoDB
            let userDoc = await User.findOne({ username: usernameKey });
            if (!userDoc) {
                userDoc = await User.create({
                    username: usernameKey,
                    displayName: trimmed,
                    contacts: []
                });
                console.log(`[DB] Created new user: ${trimmed}`);
            }

            const userIdStr = userDoc._id.toString();

            // Check if user is already connected from another tab/device
            const existingSocketId = userSocketMap.get(userIdStr);
            if (existingSocketId && existingSocketId !== socket.id) {
                // Disconnect old socket session cleanly
                io.to(existingSocketId).emit('auth:conflict', 'Logged in from another location.');
                socketUserMap.delete(existingSocketId);
            }

            // Register live socket
            socketUserMap.set(socket.id, {
                userId: userDoc._id,
                username: userDoc.displayName,
                status: 'online'
            });
            userSocketMap.set(userIdStr, socket.id);

            callback({ success: true, user: { username: userDoc.displayName, id: userIdStr } });

            // Send contact list and broadcast presence to friends
            await pushContactsToUser(userDoc._id);
            await notifyFriendsOfStatusChange(userDoc._id);

        } catch (err) {
            console.error('Register error:', err);
            callback({ success: false, message: 'Database error during login.' });
        }
    });

    // --- 2. GLOBAL USER SEARCH ---
    socket.on('users:search', async ({ query }, callback) => {
        try {
            const callerState = socketUserMap.get(socket.id);
            if (!callerState) return callback({ success: false, results: [] });

            const q = (query || '').toLowerCase().trim();
            if (!q) return callback({ success: true, results: [] });

            const callerDoc = await User.findById(callerState.userId);
            if (!callerDoc) return callback({ success: false, results: [] });

            // Search MongoDB: Exclude self and existing contacts
            const excludeIds = [callerDoc._id, ...callerDoc.contacts];
            const matches = await User.find({
                username: { $regex: q },
                _id: { $nin: excludeIds }
            })
            .limit(10)
            .select('username displayName');

            const results = matches.map(u => {
                const uSocketId = userSocketMap.get(u._id.toString());
                const live = uSocketId ? socketUserMap.get(uSocketId) : null;
                return {
                    username: u.displayName,
                    status: live ? live.status : 'offline'
                };
            });

            callback({ success: true, results });
        } catch (err) {
            console.error('Search error:', err);
            callback({ success: false, results: [] });
        }
    });

    // --- 3. ADD FRIEND / CONTACT (PERSISTED IN MONGODB) ---
    socket.on('contact:add', async ({ targetUsername }, callback) => {
        try {
            const callerState = socketUserMap.get(socket.id);
            if (!callerState) return callback({ success: false, message: 'You are not logged in.' });

            const targetKey = (targetUsername || '').toLowerCase().trim();
            const targetDoc = await User.findOne({ username: targetKey });

            if (!targetDoc) return callback({ success: false, message: 'User does not exist.' });
            if (targetDoc._id.equals(callerState.userId)) return callback({ success: false, message: 'You cannot add yourself.' });

            const callerDoc = await User.findById(callerState.userId);
            if (callerDoc.contacts.includes(targetDoc._id)) {
                return callback({ success: false, message: 'User is already in your contacts.' });
            }

            // Mutual relationship update in MongoDB
            await User.findByIdAndUpdate(callerDoc._id, { $addToSet: { contacts: targetDoc._id } });
            await User.findByIdAndUpdate(targetDoc._id, { $addToSet: { contacts: callerDoc._id } });

            // Push updated lists live to both users if online
            await pushContactsToUser(callerDoc._id);
            await pushContactsToUser(targetDoc._id);

            callback({ success: true, message: `Added ${targetDoc.displayName} to contacts!` });
        } catch (err) {
            console.error('Add contact error:', err);
            callback({ success: false, message: 'Database error adding contact.' });
        }
    });

    // --- 4. DIRECT 1-ON-1 CALL SIGNALING ---
    socket.on('call:initiate', async ({ targetUsername }, callback) => {
        try {
            const callerState = socketUserMap.get(socket.id);
            if (!callerState) return callback({ success: false, message: 'You are not logged in.' });

            const targetDoc = await User.findOne({ username: targetUsername.toLowerCase().trim() });
            if (!targetDoc) return callback({ success: false, message: 'User not found.' });

            const targetSocketId = userSocketMap.get(targetDoc._id.toString());
            if (!targetSocketId) return callback({ success: false, message: `${targetDoc.displayName} is offline.` });

            const targetLiveState = socketUserMap.get(targetSocketId);
            if (targetLiveState.status === 'busy') return callback({ success: false, message: `${targetDoc.displayName} is on another call.` });

            // Security check: verify contact relationship in DB
            const callerDoc = await User.findById(callerState.userId);
            if (!callerDoc.contacts.includes(targetDoc._id)) {
                return callback({ success: false, message: 'You must add this user as a contact first.' });
            }

            // Set both to busy
            callerState.status = 'busy';
            targetLiveState.status = 'busy';

            await notifyFriendsOfStatusChange(callerState.userId);
            await notifyFriendsOfStatusChange(targetDoc._id);

            io.to(targetSocketId).emit('call:incoming', {
                callerSocketId: socket.id,
                callerName: callerState.username,
                callType: 'video'
            });

            callback({ success: true, targetSocketId });
        } catch (err) {
            console.error('Call initiate error:', err);
            callback({ success: false, message: 'Failed to initiate call.' });
        }
    });

    socket.on('call:accept', ({ callerSocketId, callType }) => {
        const callerState = socketUserMap.get(callerSocketId);
        const recipientState = socketUserMap.get(socket.id);

        io.to(callerSocketId).emit('call:accepted', {
            responderSocketId: socket.id,
            responderName: recipientState ? recipientState.username : 'Contact',
            callType
        });
    });

    socket.on('call:reject', async ({ callerSocketId, reason }) => {
        const callerState = socketUserMap.get(callerSocketId);
        const recipientState = socketUserMap.get(socket.id);

        if (callerState) {
            callerState.status = 'online';
            await notifyFriendsOfStatusChange(callerState.userId);
        }
        if (recipientState) {
            recipientState.status = 'online';
            await notifyFriendsOfStatusChange(recipientState.userId);
        }

        io.to(callerSocketId).emit('call:rejected', { reason: reason || 'Call declined' });
    });

    socket.on('call:end', async ({ targetSocketId }) => {
        const userA = socketUserMap.get(socket.id);
        const userB = targetSocketId ? socketUserMap.get(targetSocketId) : null;

        if (userA) {
            userA.status = 'online';
            await notifyFriendsOfStatusChange(userA.userId);
        }
        if (userB) {
            userB.status = 'online';
            await notifyFriendsOfStatusChange(userB.userId);
        }

        if (targetSocketId) {
            io.to(targetSocketId).emit('call:ended');
        }
    });

    // --- 5. GROUP PASSKEY MEETINGS ---
    socket.on('create-room', async ({ passkey, maxUsers }, callback) => {
        if (rooms.has(passkey)) return callback({ success: false, message: 'Passkey exists. Try another.' });

        rooms.set(passkey, {
            maxUsers: parseInt(maxUsers, 10) || 6,
            participants: new Map([[socket.id, { isHost: true }]])
        });

        socket.join(passkey);
        socket.roomPasskey = passkey;

        const live = socketUserMap.get(socket.id);
        if (live) {
            live.status = 'busy';
            await notifyFriendsOfStatusChange(live.userId);
        }

        callback({ success: true, passkey });
    });

    socket.on('join-room', async ({ passkey }, callback) => {
        const room = rooms.get(passkey);
        if (!room) return callback({ success: false, message: 'Session not found. Check passkey.' });
        if (room.participants.size >= room.maxUsers) return callback({ success: false, message: 'Session is full.' });

        const existingUsers = Array.from(room.participants.keys());
        room.participants.set(socket.id, { isHost: false });
        socket.join(passkey);
        socket.roomPasskey = passkey;

        const live = socketUserMap.get(socket.id);
        if (live) {
            live.status = 'busy';
            await notifyFriendsOfStatusChange(live.userId);
        }

        callback({ success: true, existingUsers });
    });

    // --- 6. WEBRTC SIGNALING ROUTING ---
    socket.on('webrtc-offer', ({ targetSocketId, offer }) => {
        io.to(targetSocketId).emit('webrtc-offer', { callerSocketId: socket.id, offer });
    });

    socket.on('webrtc-answer', ({ targetSocketId, answer }) => {
        io.to(targetSocketId).emit('webrtc-answer', { responderSocketId: socket.id, answer });
    });

    socket.on('webrtc-ice-candidate', ({ targetSocketId, candidate }) => {
        io.to(targetSocketId).emit('webrtc-ice-candidate', { senderSocketId: socket.id, candidate });
    });

    // --- 7. DISCONNECTION & CLEANUP ---
    const handleDisconnection = async () => {
        // Meeting cleanup
        const passkey = socket.roomPasskey;
        if (passkey && rooms.has(passkey)) {
            const room = rooms.get(passkey);
            room.participants.delete(socket.id);
            socket.to(passkey).emit('user-left', { socketId: socket.id });
            if (room.participants.size === 0) rooms.delete(passkey);
        }

        // Live User cleanup
        const liveUser = socketUserMap.get(socket.id);
        if (liveUser) {
            const userIdStr = liveUser.userId.toString();
            socketUserMap.delete(socket.id);
            userSocketMap.delete(userIdStr);
            await notifyFriendsOfStatusChange(liveUser.userId);
        }

        console.log(`[-] Client disconnected: ${socket.id}`);
    };

    socket.on('leave-room', handleDisconnection);
    socket.on('disconnect', handleDisconnection);
});

const PORT = process.env.PORT || 5000;
server.listen(PORT, () => {
    console.log(`\n=========================================`);
    console.log(`🚀 ConnectLive Server running on port ${PORT}`);
    console.log(`=========================================\n`);
});