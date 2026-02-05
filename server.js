const WebSocket = require('ws');
const http = require('http');
const { v4: uuidv4 } = require('uuid');

// ==================== ROOM RULES CONFIGURATION ====================
const ROOM_RULES = {
  global: {
    messageTTL: 60 * 60 * 1000,        // 1 hour
    fileTTL: 60 * 60 * 1000,           // 1 hour
    maxFileSize: 2 * 1024 * 1024,      // 2 MB
  },
  private: {
    messageTTL: 12 * 60 * 60 * 1000,   // 12 hours
    fileTTL: 60 * 60 * 1000,           // 1 hour (same as global)
    maxFileSize: 2 * 1024 * 1024,      // 2 MB (same as global)
  }
};

// ==================== CONFIGURATION ====================
const CONFIG = {
  PORT: process.env.PORT || 10000,
  CLEANUP_INTERVAL: 60 * 1000, // 60 seconds
  RATE_LIMIT_MESSAGE: 3000, // 3 seconds
  RATE_LIMIT_FILE: 60000, // 60 seconds
  GLOBAL_ROOM: 'global'
};

// ==================== IN-MEMORY STORAGE ====================
const rooms = new Map(); // roomId -> Room
const users = new Map(); // userId -> User
const files = new Map(); // fileId -> FileData

// ==================== UTILITY FUNCTIONS ====================
const generateAnonymousName = () => {
  const adjectives = ['Silent', 'Swift', 'Mystic', 'Shadow', 'Bright', 'Cool', 'Wild', 'Calm', 'Brave', 'Quiet'];
  const nouns = ['Wolf', 'Fox', 'Bear', 'Eagle', 'Hawk', 'Lion', 'Tiger', 'Panda', 'Owl', 'Raven'];
  const adj = adjectives[Math.floor(Math.random() * adjectives.length)];
  const noun = nouns[Math.floor(Math.random() * nouns.length)];
  const num = Math.floor(Math.random() * 900) + 100;
  return `${adj}${noun}#${num}`;
};

const generateRoomKey = () => {
  return Math.random().toString(36).substring(2, 10).toUpperCase();
};

const createRoom = (roomId, isPrivate = false, roomKey = null) => {
  const room = {
    id: roomId,
    isPrivate,
    roomKey,
    users: new Map(),
    messages: [],
    createdAt: Date.now()
  };
  rooms.set(roomId, room);
  return room;
};

const getOrCreateGlobalRoom = () => {
  if (!rooms.has(CONFIG.GLOBAL_ROOM)) {
    createRoom(CONFIG.GLOBAL_ROOM, false);
  }
  return rooms.get(CONFIG.GLOBAL_ROOM);
};

// Get TTL for a room
const getRoomTTL = (room, isFile = false) => {
  const rules = room.isPrivate ? ROOM_RULES.private : ROOM_RULES.global;
  return isFile ? rules.fileTTL : rules.messageTTL;
};

// Get max file size for a room
const getRoomMaxFileSize = (room) => {
  return room.isPrivate ? ROOM_RULES.private.maxFileSize : ROOM_RULES.global.maxFileSize;
};

// ==================== RATE LIMITING ====================
const checkRateLimit = (user, type) => {
  const now = Date.now();
  const limit = type === 'message' ? CONFIG.RATE_LIMIT_MESSAGE : CONFIG.RATE_LIMIT_FILE;
  const lastTime = type === 'message' ? user.lastMessageTime : user.lastFileTime;
  
  if (lastTime && now - lastTime < limit) {
    return false;
  }
  
  if (type === 'message') {
    user.lastMessageTime = now;
  } else {
    user.lastFileTime = now;
  }
  return true;
};

// ==================== CLEANUP MECHANISM ====================
const cleanup = () => {
  const now = Date.now();
  
  // Clean up expired messages in all rooms
  rooms.forEach((room, roomId) => {
    const initialLength = room.messages.length;
    
    room.messages = room.messages.filter(msg => {
      const ttl = getRoomTTL(room, msg.type === 'file');
      return now - msg.timestamp < ttl;
    });
    
    // Notify clients about removed messages
    if (room.messages.length < initialLength) {
      broadcastToRoom(room, {
        type: 'messages_updated',
        messages: room.messages.map(m => {
          const ttl = getRoomTTL(room, m.type === 'file');
          return {
            ...m,
            remainingTime: Math.max(0, ttl - (now - m.timestamp))
          };
        })
      });
    }
  });
  
  // Clean up expired files (use global file TTL)
  files.forEach((fileData, fileId) => {
    if (now - fileData.timestamp > ROOM_RULES.global.fileTTL) {
      files.delete(fileId);
    }
  });
  
  // Clean up empty private rooms (older than 1 hour)
  rooms.forEach((room, roomId) => {
    if (roomId !== CONFIG.GLOBAL_ROOM && room.users.size === 0 && now - room.createdAt > 60 * 60 * 1000) {
      rooms.delete(roomId);
    }
  });
};

setInterval(cleanup, CONFIG.CLEANUP_INTERVAL);

// ==================== BROADCAST FUNCTIONS ====================
const broadcastToRoom = (room, data, excludeUserId = null) => {
  room.users.forEach((user, userId) => {
    if (userId !== excludeUserId && user.ws.readyState === WebSocket.OPEN) {
      user.ws.send(JSON.stringify(data));
    }
  });
};

const broadcastUserList = (room) => {
  const userList = Array.from(room.users.values()).map(u => ({
    id: u.id,
    name: u.name
  }));
  
  broadcastToRoom(room, {
    type: 'user_list',
    users: userList
  });
};

// ==================== HTTP SERVER ====================
const server = http.createServer((req, res) => {
  // CORS headers
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  
  if (req.method === 'OPTIONS') {
    res.writeHead(200);
    res.end();
    return;
  }
  
  // Health check endpoint
  if (req.url === '/health' && req.method === 'GET') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ 
      status: 'ok', 
      timestamp: Date.now(),
      note: 'LiveDrop server - ephemeral chat'
    }));
    return;
  }
  
  // File download endpoint
  if (req.url.startsWith('/file/') && req.method === 'GET') {
    const fileId = req.url.split('/')[2];
    const fileData = files.get(fileId);
    
    if (!fileData) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'File not found or expired' }));
      return;
    }
    
    res.writeHead(200, {
      'Content-Type': fileData.mimeType,
      'Content-Disposition': `attachment; filename="${fileData.filename}"`,
      'Content-Length': fileData.data.length
    });
    res.end(fileData.data);
    return;
  }
  
  // 404 for other routes
  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ error: 'Not found' }));
});

// ==================== WEBSOCKET SERVER ====================
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
  const userId = uuidv4();
  const userName = generateAnonymousName();
  
  const user = {
    id: userId,
    name: userName,
    ws,
    roomId: null,
    lastMessageTime: 0,
    lastFileTime: 0,
    joinedAt: Date.now()
  };
  
  users.set(userId, user);
  
  // Send welcome message with user info
  ws.send(JSON.stringify({
    type: 'connected',
    userId,
    userName,
    message: 'Welcome to LiveDrop! You are now connected to the global chat.'
  }));
  
  // Auto-join global room
  const globalRoom = getOrCreateGlobalRoom();
  globalRoom.users.set(userId, user);
  user.roomId = CONFIG.GLOBAL_ROOM;
  
  // Send recent messages from global room
  const now = Date.now();
  const messageTTL = getRoomTTL(globalRoom, false);
  const fileTTL = getRoomTTL(globalRoom, true);
  
  const recentMessages = globalRoom.messages
    .filter(msg => {
      const ttl = msg.type === 'file' ? fileTTL : messageTTL;
      return now - msg.timestamp < ttl;
    })
    .map(msg => {
      const ttl = msg.type === 'file' ? fileTTL : messageTTL;
      return {
        ...msg,
        remainingTime: Math.max(0, ttl - (now - msg.timestamp))
      };
    });
  
  ws.send(JSON.stringify({
    type: 'room_joined',
    roomId: CONFIG.GLOBAL_ROOM,
    roomName: 'Global Chat',
    isPrivate: false,
    messages: recentMessages
  }));
  
  // Notify others in global room
  broadcastToRoom(globalRoom, {
    type: 'system_message',
    message: `${userName} joined the chat`,
    timestamp: Date.now()
  }, userId);
  
  broadcastUserList(globalRoom);
  
  // Handle messages
  ws.on('message', (data) => {
    try {
      const message = JSON.parse(data);
      handleMessage(user, message);
    } catch (err) {
      ws.send(JSON.stringify({
        type: 'error',
        message: 'Invalid message format'
      }));
    }
  });
  
  // Handle disconnect
  ws.on('close', () => {
    const room = rooms.get(user.roomId);
    if (room) {
      room.users.delete(userId);
      
      broadcastToRoom(room, {
        type: 'system_message',
        message: `${userName} left the chat`,
        timestamp: Date.now()
      });
      
      broadcastUserList(room);
    }
    users.delete(userId);
  });
  
  // Handle errors
  ws.on('error', (err) => {
    console.error(`WebSocket error for user ${userId}:`, err.message);
  });
});

// ==================== MESSAGE HANDLER ====================
const handleMessage = (user, message) => {
  const room = rooms.get(user.roomId);
  
  if (!room) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'You are not in a room'
    }));
    return;
  }
  
  switch (message.type) {
    case 'chat_message':
      handleChatMessage(user, room, message);
      break;
      
    case 'file_upload':
      handleFileUpload(user, room, message);
      break;
      
    case 'create_private_room':
      handleCreatePrivateRoom(user, message);
      break;
      
    case 'join_private_room':
      handleJoinPrivateRoom(user, message);
      break;
      
    case 'leave_room':
      handleLeaveRoom(user);
      break;
      
    case 'typing':
      handleTyping(user, room, message);
      break;
      
    default:
      user.ws.send(JSON.stringify({
        type: 'error',
        message: 'Unknown message type'
      }));
  }
};

const handleChatMessage = (user, room, message) => {
  // Rate limiting
  if (!checkRateLimit(user, 'message')) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Please wait before sending another message'
    }));
    return;
  }
  
  if (!message.content || message.content.trim().length === 0) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Message cannot be empty'
    }));
    return;
  }
  
  if (message.content.length > 2000) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Message too long (max 2000 characters)'
    }));
    return;
  }
  
  const messageTTL = getRoomTTL(room, false);
  
  const chatMessage = {
    id: uuidv4(),
    type: 'text',
    senderId: user.id,
    senderName: user.name,
    content: message.content.trim(),
    timestamp: Date.now(),
    remainingTime: messageTTL
  };
  
  room.messages.push(chatMessage);
  
  broadcastToRoom(room, {
    type: 'new_message',
    message: chatMessage
  });
};

const handleFileUpload = (user, room, message) => {
  // Rate limiting
  if (!checkRateLimit(user, 'file')) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Please wait before uploading another file'
    }));
    return;
  }
  
  if (!message.fileData || !message.filename) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Invalid file data'
    }));
    return;
  }
  
  // Decode base64 file data
  const buffer = Buffer.from(message.fileData, 'base64');
  const maxFileSize = getRoomMaxFileSize(room);
  
  if (buffer.length > maxFileSize) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: `File too large (max ${maxFileSize / (1024 * 1024)} MB)`
    }));
    return;
  }
  
  const fileId = uuidv4();
  const fileData = {
    id: fileId,
    data: buffer,
    filename: message.filename,
    mimeType: message.mimeType || 'application/octet-stream',
    timestamp: Date.now(),
    senderId: user.id,
    roomId: room.id
  };
  
  files.set(fileId, fileData);
  
  const fileTTL = getRoomTTL(room, true);
  
  const fileMessage = {
    id: uuidv4(),
    type: 'file',
    senderId: user.id,
    senderName: user.name,
    fileId: fileId,
    filename: message.filename,
    fileSize: buffer.length,
    timestamp: Date.now(),
    remainingTime: fileTTL
  };
  
  room.messages.push(fileMessage);
  
  broadcastToRoom(room, {
    type: 'new_message',
    message: fileMessage
  });
};

const handleCreatePrivateRoom = (user, message) => {
  const roomId = uuidv4().substring(0, 8);
  const roomKey = generateRoomKey();
  
  const privateRoom = createRoom(roomId, true, roomKey);
  
  // Leave current room
  const currentRoom = rooms.get(user.roomId);
  if (currentRoom) {
    currentRoom.users.delete(user.id);
    broadcastUserList(currentRoom);
  }
  
  // Join private room
  privateRoom.users.set(user.id, user);
  user.roomId = roomId;
  
  user.ws.send(JSON.stringify({
    type: 'private_room_created',
    roomId,
    roomKey,
    message: 'Private room created! Share the Room ID and Key with others to invite them.'
  }));
  
  user.ws.send(JSON.stringify({
    type: 'room_joined',
    roomId,
    roomName: 'Private Room',
    isPrivate: true,
    messages: []
  }));
  
  broadcastUserList(privateRoom);
};

const handleJoinPrivateRoom = (user, message) => {
  const { roomId, roomKey, userName } = message;
  
  if (!roomId || !roomKey) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Room ID and Key are required'
    }));
    return;
  }
  
  const room = rooms.get(roomId);
  
  if (!room || !room.isPrivate) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Room not found'
    }));
    return;
  }
  
  if (room.roomKey !== roomKey.toUpperCase()) {
    user.ws.send(JSON.stringify({
      type: 'error',
      message: 'Invalid room key'
    }));
    return;
  }
  
  // Check for duplicate username in private room
  if (userName) {
    const normalizedName = userName.trim();
    if (normalizedName.length < 2 || normalizedName.length > 20) {
      user.ws.send(JSON.stringify({
        type: 'error',
        message: 'Username must be 2-20 characters'
      }));
      return;
    }
    
    const existingUser = Array.from(room.users.values()).find(u => 
      u.name.toLowerCase() === normalizedName.toLowerCase()
    );
    
    if (existingUser) {
      user.ws.send(JSON.stringify({
        type: 'error',
        message: 'Username already taken in this room'
      }));
      return;
    }
    
    user.name = normalizedName;
  }
  
  // Leave current room
  const currentRoom = rooms.get(user.roomId);
  if (currentRoom) {
    currentRoom.users.delete(user.id);
    broadcastToRoom(currentRoom, {
      type: 'system_message',
      message: `${user.name} left the chat`,
      timestamp: Date.now()
    });
    broadcastUserList(currentRoom);
  }
  
  // Join private room
  room.users.set(user.id, user);
  user.roomId = roomId;
  
  const now = Date.now();
  const messageTTL = getRoomTTL(room, false);
  const fileTTL = getRoomTTL(room, true);
  
  const recentMessages = room.messages
    .filter(msg => {
      const ttl = msg.type === 'file' ? fileTTL : messageTTL;
      return now - msg.timestamp < ttl;
    })
    .map(msg => {
      const ttl = msg.type === 'file' ? fileTTL : messageTTL;
      return {
        ...msg,
        remainingTime: Math.max(0, ttl - (now - msg.timestamp))
      };
    });
  
  user.ws.send(JSON.stringify({
    type: 'room_joined',
    roomId,
    roomName: 'Private Room',
    isPrivate: true,
    messages: recentMessages
  }));
  
  broadcastToRoom(room, {
    type: 'system_message',
    message: `${user.name} joined the room`,
    timestamp: Date.now()
  }, user.id);
  
  broadcastUserList(room);
};

const handleLeaveRoom = (user) => {
  const room = rooms.get(user.roomId);
  if (room) {
    room.users.delete(user.id);
    
    broadcastToRoom(room, {
      type: 'system_message',
      message: `${user.name} left the chat`,
      timestamp: Date.now()
    });
    
    broadcastUserList(room);
  }
  
  // Rejoin global room
  const globalRoom = getOrCreateGlobalRoom();
  globalRoom.users.set(user.id, user);
  user.roomId = CONFIG.GLOBAL_ROOM;
  user.name = generateAnonymousName();
  
  const now = Date.now();
  const messageTTL = getRoomTTL(globalRoom, false);
  const fileTTL = getRoomTTL(globalRoom, true);
  
  const recentMessages = globalRoom.messages
    .filter(msg => {
      const ttl = msg.type === 'file' ? fileTTL : messageTTL;
      return now - msg.timestamp < ttl;
    })
    .map(msg => {
      const ttl = msg.type === 'file' ? fileTTL : messageTTL;
      return {
        ...msg,
        remainingTime: Math.max(0, ttl - (now - msg.timestamp))
      };
    });
  
  user.ws.send(JSON.stringify({
    type: 'room_joined',
    roomId: CONFIG.GLOBAL_ROOM,
    roomName: 'Global Chat',
    isPrivate: false,
    messages: recentMessages
  }));
  
  broadcastUserList(globalRoom);
};

const handleTyping = (user, room, message) => {
  broadcastToRoom(room, {
    type: 'typing',
    userId: user.id,
    userName: user.name,
    isTyping: message.isTyping
  }, user.id);
};

// ==================== START SERVER ====================
server.listen(CONFIG.PORT, () => {
  console.log(`LiveDrop Server running on port ${CONFIG.PORT}`);
  console.log(`WebSocket server ready`);
  console.log(`Health check: http://localhost:${CONFIG.PORT}/health`);
  console.log('');
  console.log('Room Rules:');
  console.log('  Global:  Messages 1h, Files 1h, Max 2MB');
  console.log('  Private: Messages 12h, Files 1h, Max 2MB');
  console.log('');
  console.log('Note: All data is in-memory. Server restart = data gone.');
});
