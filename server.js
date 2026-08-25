require('dotenv').config();
const express = require('express');
const compression = require('compression');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const mongoose = require('mongoose');
const bcrypt = require('bcryptjs');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
    cors: { origin: "*", methods: ["GET", "POST"] }
});

app.use(compression());
app.use(express.static(path.join(__dirname), { maxAge: '1h' }));

// ==========================================
// 1. MONGODB CONNECTION & USER SCHEMA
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
    displayName: { type: String, required: true, trim: true },
    password: { type: String, required: true },
    contacts: [{ type: mongoose.Schema.Types.ObjectId, ref: 'User' }]
}, { timestamps: true });

const User = mongoose.model('User', userSchema);

// ==========================================
// 2. LIVE EPHEMERAL STATE (In-Memory)
// ==========================================
// socketUserMap: socketId -> { userId, username, status: 'online' | 'busy' }
const socketUserMap = new Map();
// userSocketMap: userIdString -> socketId
const userSocketMap = new Map();
// rooms: passkey -> { maxUsers, participants: Map(socketId -> { isHost }) }
const rooms = new Map();

// Helper: Push tailored contact list to a specific user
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

// Helper: Notify friends of presence update
const notifyFriendsOfStatusChange = async (userId) => {
    try {
        const userDoc = await User.findById(userId);
        if (!userDoc) return;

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

    // --- 1. USER REGISTRATION (WITH PASSWORD) ---
    socket.on('auth:register', async ({ username, displayName, password }, callback) => {
        try {
            const cleanUsername = (username || '').toLowerCase().trim();
            const cleanDisplayName = (displayName || username || '').trim();
            const rawPassword = (password || '').trim();

            if (!cleanUsername || cleanUsername.length < 3) {
                return callback({ success: false, message: 'Username must be at least 3 characters.' });
            }
            if (!rawPassword || rawPassword.length < 6) {
                return callback({ success: false, message: 'Password must be at least 6 characters.' });
            }

            const existing = await User.findOne({ username: cleanUsername });
            if (existing) {
                return callback({ success: false, message: 'Username is already taken.' });
            }

            // Hash password
            const hashedPassword = await bcrypt.hash(rawPassword, 10);

            const newUser = await User.create({
                username: cleanUsername,
                displayName: cleanDisplayName,
                password: hashedPassword,
                contacts: []
            });

            const userIdStr = newUser._id.toString();

            // Set socket session
            socketUserMap.set(socket.id, {
                userId: newUser._id,
                username: newUser.displayName,
                status: 'online'
            });
            userSocketMap.set(userIdStr, socket.id);

            console.log(`[DB] Registered user: ${newUser.displayName}`);
            callback({
                success: true,
                user: { id: userIdStr, username: newUser.displayName, handle: newUser.username }
            });

            await pushContactsToUser(newUser._id);
        } catch (err) {
            console.error('Registration error:', err);
            callback({ success: false, message: 'Registration failed due to server error.' });
        }
    });

    // --- 2. USER LOGIN ---
    socket.on('auth:login', async ({ username, password }, callback) => {
        try {
            const cleanUsername = (username || '').toLowerCase().trim();
            const rawPassword = (password || '').trim();

            if (!cleanUsername || !rawPassword) {
                return callback({ success: false, message: 'Please enter username and password.' });
            }

            const userDoc = await User.findOne({ username: cleanUsername });
            if (!userDoc) {
                return callback({ success: false, message: 'Invalid username or password.' });
            }

            const isMatch = await bcrypt.compare(rawPassword, userDoc.password);
            if (!isMatch) {
                return callback({ success: false, message: 'Invalid username or password.' });
            }

            const userIdStr = userDoc._id.toString();

            // Disconnect old socket if active
            const oldSocketId = userSocketMap.get(userIdStr);
            if (oldSocketId && oldSocketId !== socket.id) {
                io.to(oldSocketId).emit('auth:conflict', 'Session started on another device.');
                socketUserMap.delete(oldSocketId);
            }

            socketUserMap.set(socket.id, {
                userId: userDoc._id,
                username: userDoc.displayName,
                status: 'online'
            });
            userSocketMap.set(userIdStr, socket.id);

            callback({
                success: true,
                user: { id: userIdStr, username: userDoc.displayName, handle: userDoc.username }
            });

            await pushContactsToUser(userDoc._id);
            await notifyFriendsOfStatusChange(userDoc._id);
        } catch (err) {
            console.error('Login error:', err);
            callback({ success: false, message: 'Login failed due to server error.' });
        }
    });

    // --- 3. SESSION RESTORE (AUTO-LOGIN ON RELOAD) ---
    socket.on('auth:session-restore', async ({ userId }, callback) => {
        try {
            if (!userId) return callback({ success: false });

            const userDoc = await User.findById(userId);
            if (!userDoc) return callback({ success: false, message: 'User account not found.' });

            const userIdStr = userDoc._id.toString();

            socketUserMap.set(socket.id, {
                userId: userDoc._id,
                username: userDoc.displayName,
                status: 'online'
            });
            userSocketMap.set(userIdStr, socket.id);

            callback({
                success: true,
                user: { id: userIdStr, username: userDoc.displayName, handle: userDoc.username }
            });

            await pushContactsToUser(userDoc._id);
            await notifyFriendsOfStatusChange(userDoc._id);
        } catch (err) {
            callback({ success: false });
        }
    });

    // --- 4. USER LOGOUT ---
    socket.on('auth:logout', async (callback) => {
        const live = socketUserMap.get(socket.id);
        if (live) {
            const userIdStr = live.userId.toString();
            socketUserMap.delete(socket.id);
            userSocketMap.delete(userIdStr);
            await notifyFriendsOfStatusChange(live.userId);
        }
        if (callback) callback({ success: true });
    });

    // --- 5. DELETE ACCOUNT ---
    socket.on('user:delete-account', async (callback) => {
        try {
            const live = socketUserMap.get(socket.id);
            if (!live) return callback({ success: false, message: 'You are not logged in.' });

            const userId = live.userId;
            const userIdStr = userId.toString();

            // 1. Remove this user ID from all other users' contact arrays
            await User.updateMany(
                { contacts: userId },
                { $pull: { contacts: userId } }
            );

            // 2. Notify all contacts so their UI updates immediately
            const userDoc = await User.findById(userId);
            if (userDoc && userDoc.contacts.length > 0) {
                for (const contactId of userDoc.contacts) {
                    pushContactsToUser(contactId);
                }
            }

            // 3. Delete the user document permanently
            await User.findByIdAndDelete(userId);

            // 4. Remove active socket mappings
            socketUserMap.delete(socket.id);
            userSocketMap.delete(userIdStr);

            console.log(`[DB] Deleted user account: ${live.username} (${userIdStr})`);
            callback({ success: true });
        } catch (err) {
            console.error('Delete account error:', err);
            callback({ success: false, message: 'Failed to delete account.' });
        }
    });

    // --- 6. GLOBAL USER SEARCH ---
    socket.on('users:search', async ({ query }, callback) => {
        try {
            const callerState = socketUserMap.get(socket.id);
            if (!callerState) return callback({ success: false, results: [] });

            const q = (query || '').toLowerCase().trim();
            if (!q) return callback({ success: true, results: [] });

            const callerDoc = await User.findById(callerState.userId);
            if (!callerDoc) return callback({ success: false, results: [] });

            const excludeIds = [callerDoc._id, ...callerDoc.contacts];
            const matches = await User.find({
                $or: [
                    { username: { $regex: q } },
                    { displayName: { $regex: q, $options: 'i' } }
                ],
                _id: { $nin: excludeIds }
            })
            .limit(10)
            .select('username displayName');

            const results = matches.map(u => {
                const uSocketId = userSocketMap.get(u._id.toString());
                const live = uSocketId ? socketUserMap.get(uSocketId) : null;
                return {
                    username: u.displayName,
                    handle: u.username,
                    status: live ? live.status : 'offline'
                };
            });

            callback({ success: true, results });
        } catch (err) {
            console.error('Search error:', err);
            callback({ success: false, results: [] });
        }
    });

    // --- 7. ADD FRIEND / CONTACT ---
    socket.on('contact:add', async ({ targetUsername }, callback) => {
        try {
            const callerState = socketUserMap.get(socket.id);
            if (!callerState) return callback({ success: false, message: 'You are not logged in.' });

            const targetKey = (targetUsername || '').toLowerCase().trim();
            const targetDoc = await User.findOne({
                $or: [{ username: targetKey }, { displayName: targetUsername }]
            });

            if (!targetDoc) return callback({ success: false, message: 'User does not exist.' });
            if (targetDoc._id.equals(callerState.userId)) return callback({ success: false, message: 'You cannot add yourself.' });

            const callerDoc = await User.findById(callerState.userId);
            if (callerDoc.contacts.includes(targetDoc._id)) {
                return callback({ success: false, message: 'User is already in your contacts.' });
            }

            await User.findByIdAndUpdate(callerDoc._id, { $addToSet: { contacts: targetDoc._id } });
            await User.findByIdAndUpdate(targetDoc._id, { $addToSet: { contacts: callerDoc._id } });

            await pushContactsToUser(callerDoc._id);
            await pushContactsToUser(targetDoc._id);

            callback({ success: true, message: `Added ${targetDoc.displayName} to contacts!` });
        } catch (err) {
            console.error('Add contact error:', err);
            callback({ success: false, message: 'Database error adding contact.' });
        }
    });

    // --- 8. DIRECT CALL SIGNALING ---
    socket.on('call:initiate', async ({ targetUsername, callType }, callback) => {
        try {
            const callerState = socketUserMap.get(socket.id);
            if (!callerState) return callback({ success: false, message: 'You are not logged in.' });

            const targetDoc = await User.findOne({
                $or: [{ displayName: targetUsername }, { username: targetUsername.toLowerCase().trim() }]
            });
            if (!targetDoc) return callback({ success: false, message: 'User not found.' });

            const targetSocketId = userSocketMap.get(targetDoc._id.toString());
            if (!targetSocketId) return callback({ success: false, message: `${targetDoc.displayName} is offline.` });

            const targetLiveState = socketUserMap.get(targetSocketId);
            if (targetLiveState.status === 'busy') return callback({ success: false, message: `${targetDoc.displayName} is on another call.` });

            const callerDoc = await User.findById(callerState.userId);
            if (!callerDoc.contacts.includes(targetDoc._id)) {
                return callback({ success: false, message: 'You must add this user as a contact first.' });
            }

            callerState.status = 'busy';
            targetLiveState.status = 'busy';

            await notifyFriendsOfStatusChange(callerState.userId);
            await notifyFriendsOfStatusChange(targetDoc._id);

            io.to(targetSocketId).emit('call:incoming', {
                callerSocketId: socket.id,
                callerName: callerState.username,
                callType: callType || 'video'
            });

            callback({ success: true, targetSocketId });
        } catch (err) {
            console.error('Call initiate error:', err);
            callback({ success: false, message: 'Failed to initiate call.' });
        }
    });

    socket.on('call:accept', ({ callerSocketId, callType }) => {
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

    // --- 9. GROUP MEETINGS & WEBRTC SIGNALING ---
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

    socket.on('webrtc-offer', ({ targetSocketId, offer }) => {
        io.to(targetSocketId).emit('webrtc-offer', { callerSocketId: socket.id, offer });
    });

    socket.on('webrtc-answer', ({ targetSocketId, answer }) => {
        io.to(targetSocketId).emit('webrtc-answer', { responderSocketId: socket.id, answer });
    });

    socket.on('webrtc-ice-candidate', ({ targetSocketId, candidate }) => {
        io.to(targetSocketId).emit('webrtc-ice-candidate', { senderSocketId: socket.id, candidate });
    });

    // --- 10. DISCONNECTION & CLEANUP ---
    const handleDisconnection = async () => {
        const passkey = socket.roomPasskey;
        if (passkey && rooms.has(passkey)) {
            const room = rooms.get(passkey);
            room.participants.delete(socket.id);
            socket.to(passkey).emit('user-left', { socketId: socket.id });
            if (room.participants.size === 0) rooms.delete(passkey);
        }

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