const { Worker } = require('bullmq');
const { WAHA_HEADERS, WAHA_BASE_API, MESSAGE_TYPE_POLL, MESSAGE_TYPE_TEXT } = require('./utils/constants');
const { wahaPollApi, wahaSendMessageApi } = require('./helpers/sendMessage');
const { default: axios } = require('axios');
const {redisClient} = require('./index')

const delay = (ms) => new Promise(res => setTimeout(res, ms));

const worker = new Worker('wapi-service', async (job) => {
  const { message_body, shop_payload, callback_url } = job.data; 
  const { chatId, session, messageType, text } = message_body;
  
  if (messageType === MESSAGE_TYPE_TEXT) {
    await axios.post(`${WAHA_BASE_API}/startTyping`, { chatId, session }, { headers: WAHA_HEADERS }).catch(() => {});
  }

  // 2. GENERATE RANDOM JITTER (22 to 40 seconds)
  const randomMs = Math.floor(Math.random() * (50000 - 22000 + 1) + 22000);
  console.log(`[${shop_payload.shop}] Humanizing: Typing for ${randomMs / 1000}s...`);
  await delay(randomMs);

  try {
    // 3. SEND MESSAGE
    let chatID = message_body.chatId;
    if (chatID && !chatID.endsWith('@c.us') && !chatID.endsWith('@lid')) {
        chatID = `${chatID}@c.us`;
    }
    message_body.chatId = chatID;

    let response;
    if (messageType === MESSAGE_TYPE_POLL) {
      response = await wahaPollApi(`${WAHA_BASE_API}/sendPoll`, message_body);
      if (response.status < 200 || response.status >= 300) {
          throw new Error(`WAHA API failed with status: ${response.status}`);
      }

      // Optional: Check if the WAHA response body contains an ID (confirmation of sending)
      if (!response.data?.id) {
          throw new Error("WAHA accepted the request but did not return a message ID");
      }
      
      const messageId = response.data.id.id; 
      const cleanId = chatId.split('@')[0];
      await redisClient.set(`poll:${messageId}`, `${shop_payload.shop}|${shop_payload.id}|${cleanId}`, "EX", 86400);

    } else if (messageType === MESSAGE_TYPE_TEXT) {
      response = await wahaSendMessageApi(`${WAHA_BASE_API}/sendText`, message_body);
      await axios.post(`${WAHA_BASE_API}/stopTyping`, { chatId, session }, { headers: WAHA_HEADERS }).catch(() => {});
    }

    // 4. STOP TYPING (Only after message is sent)

    if (response.status < 200 || response.status >= 300) {
          if(callback_url) {
            // 5. CALLBACK IF URL PROVIDED
            await axios.post(callback_url, {
              status: 'failed',
              shop_payload,
              message_body,
              response: null
            }).catch((cbErr) => {
              console.error('Callback Error:', cbErr.message);
            });
          }
          throw new Error(`WAHA API failed with status: ${response.status}`);

    }

    console.log(`✅ Message sent for ${shop_payload.shop} to ${message_body.chatId}`);

    if(callback_url) {
      // 5. CALLBACK IF URL PROVIDED
      await axios.post(callback_url, {
        status: 'sent',
        shop_payload,
        message_body,
        response: response.data
      }).catch((cbErr) => {
        console.error('Callback Error:', cbErr.message);
      });
    } 


    return {data: { success: true }};
  } catch (error) {
    // Ensure typing stops even if sending fails
    await axios.post(`${WAHA_BASE_API}/stopTyping`, { chatId, session }, { headers: WAHA_HEADERS }).catch(() => {});
    console.error('Worker Error:', error.message);
    
    if(callback_url) {
      // 5. CALLBACK IF URL PROVIDED
      await axios.post(callback_url, {
        status: 'failed',
        shop_payload,
        message_body,
        response: null
      }).catch((cbErr) => {
        console.error('Callback Error:', cbErr.message);
      });
    }

    throw error; 
  }
}, { 
  connection: { host: '127.0.0.1', port: 6379, password: process.env.REDIS_PASSWORD },
  concurrency: 20, // Increased concurrency because limiter handles the speed
  lockDuration: 240000, 
  stalledInterval: 60000,  
  maxStalledCount: 1,       
  
  // --- PER-SESSION RATE LIMITING ---
  limiter: {
    max: 1,           
    duration: 60000,  
    groupKey: 'groupKey' 
// Tells BullMQ to limit based on job.opts.group.id (the shop domain)
  }
});

worker.on('active', (job) => console.log(`🚀 Worker started processing job ${job.id}`));
worker.on('ready', () => console.log('✅ Worker is officially connected to Redis'));
worker.on('failed', (job, err) => console.error(`❌ Job ${job.id} failed:`, err.message));