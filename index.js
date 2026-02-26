require('dotenv').config(); 
const cron = require('node-cron');
const WebSocket = require('ws');
const express = require('express');
const { Queue } = require('bullmq');
const axios = require('axios');
const { Redis } = require('ioredis');
const { handleWahaEvent } = require('./helpers/events');
const { CONFIR_ORDER, CANCEL_ORDER, MESSAGE_TYPE_TEXT, MESSAGE_TYPE_POLL, WAHA_BASE_API, WAHA_HEADERS, WAHA_WS_URL } = require('./utils/constants');
const { isBotInSleepMode } = require('./helpers/coolDown');

const app = express();

app.use(express.json());

const socket = new WebSocket(WAHA_WS_URL);

socket.on('open', () => {
    console.log('✅ Connected to WAHA WebSocket');
});

const redisClient = new Redis({
    host: '127.0.0.1', 
    port: 6379,
    password: process.env.REDIS_PASSWORD,
    maxRetriesPerRequest: null 
});

// 2. Initialize the Queue
// const messageQueue = new Queue('wapi-service', { connection: redisClient });
const messageQueue = new Queue('scheduler-wapi-service', { connection: redisClient });

// 3. Import the worker AFTER the connection logic is established
// This ensures that when the worker starts, the environment is fully ready.
module.exports = { redisClient };
require('./worker'); 
require('./campaign_worker'); 
require('./checkout_reminder_worker'); 

app.post('/queue/add-message', async (req, res) => {
  const { secret_key, message_body, shop_payload, callback_url } = req.body;

  // Validate Secret Key
  if (secret_key !== process.env.INTERNAL_SECRET_KEY) {
    return res.status(401).json({ error: 'Unauthorized' });
  }

  try {
    // Add to BullMQ Queue
    const { messageType } = message_body;
    let extraDelay = 0;
    const dynamicDelay = await isBotInSleepMode(messageType, redisClient)

    console.log('🔄 Adding message to queue for:', message_body, shop_payload);
    const groupKey = shop_payload.shop; 
    const uniqueJobId = `order-${shop_payload.id}-${message_body.messageType}`;
    await messageQueue.add('send-whatsapp', {
      message_body,
      shop_payload,
      callback_url
    }, { 
      jobId: uniqueJobId, // This prevents duplicates
      delay: dynamicDelay,
      removeOnComplete: true, // Clean up Redis memory
      removeOnFail: { age: 24 * 3600 } ,// Keep failed jobs for 24h for debugging
      groupKey: groupKey 

    });

    console.log('✅ Message queued successfully for:', message_body.chatId);
    res.json({ success: true, message: 'Message queued' });
  } catch (error) {
    console.error('❌ Error adding to queue:', error.message);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.post('/job/bulk-campaign', async (req, res) => {
  const { secret_key, campaign_data, scheduled_time, shop_payload } = req.body;

  // 1. Security Check
  if (secret_key !== process.env.INTERNAL_SECRET_KEY) {
    return res.status(401).json({ error: 'Unauthorized' });
  }

  try {
    // 2. Calculate the Delay
    const targetTime = new Date(scheduled_time).getTime();
    const currentTime = Date.now();
    const delay = targetTime - currentTime;

    if (delay < 0) {
      return res.status(400).json({ error: 'Scheduled time must be in the future' });
    }

    console.log(`🚀 Scheduling bulk campaign for: ${scheduled_time}`);

    // 3. Add multiple jobs to the queue
    // campaign_data should be an array of { chatId, message_body }
    const jobs = campaign_data.map((item) => {
      // Unique ID prevents double-sending if FE hits the API twice
      const uniqueJobId = `bulk-${shop_payload.shop}-${item.chatId}-${targetTime}`;

      return {
        name: 'send-whatsapp',
        data: {
          message_body: item.message_body,
          shop_payload,
          chatId: item.chatId,
          is_bulk: true
        },
        opts: {
          jobId: uniqueJobId,
          delay: delay, // BullMQ sleeps until this time
          removeOnComplete: true,
          removeOnFail: { age: 24 * 3600 },
          groupKey: shop_payload.shop // Keeps messages for one shop in order
        }
      };
    });

    // Bulk add is more efficient than a loop
    await messageQueue.addBulk(jobs);

    res.json({ 
      success: true, 
      message: `${jobs.length} messages scheduled for ${scheduled_time}` 
    });

  } catch (error) {
    console.error('❌ Bulk Queue Error:', error.message);
    res.status(500).json({ success: false, error: error.message });
  }
});

const delay = (ms) => new Promise(res => setTimeout(res, ms));

app.post('/waha-events', async (req, res) => {
    const { event, payload } = req.body;
  // console.log(event, "waha event received")
    try {
      const allowedEvents = ['message', 'poll.vote'];
      if (!allowedEvents.includes(event)) {
        return res.sendStatus(200); 
      }
      
      if (payload.fromMe === true) {
        console.log("mesage from me")
        return res.sendStatus(200); 
      }
      
      // for webjs engine
      if (event === 'poll.vote') {
          console.log('📩 Received Waha Event:', event, new Date().toDateString());
          
          if(payload.vote && payload?.vote?.fromMe === true){
              console.log("mesage vote from me")
              return res.sendStatus(200); 
          }
         
          console.log(payload._data.parentMessage.id.id)

          const pollMessageId = payload._data?.parentMessage?.id?.id;

          if (pollMessageId) {
              // 2. Fetch the metadata from Redis
              const metadata = await redisClient.get(`poll:${pollMessageId}`);
              
              if (metadata) {
                  const [shopDomain, orderId, chatId] = metadata.split('|');
                  console.log(`✅ Verified via Redis: Shop ${shopDomain}, Order ${orderId}`);
                  await redisClient.del(`poll:${pollMessageId}`);
                  // 3. Process vote and update Shopify
                  // ... Call your Shopify API ...
              
                  const isConfirmed = payload.vote.selectedOptions[0] === CONFIR_ORDER
                  // if(!isConfirmed && !isCancel) return 
                  console.log(isConfirmed, "poll selection")
                  const tgasResp =  await axios.post(`http://localhost:${process.env.SHOPIFY_APP_PORT}/api/update_tags`, {
                      phone: chatId,// The @lid or @c.us ID
                      tag: isConfirmed ? 0 : 1,
                      shopDomain
                    }, {
                      headers: { 'X-Api-Secret': process.env.INTERNAL_SECRET_KEY }
                  });
            }
          }
      }

      //  for gows engine
      // if (event === 'poll.vote') {
      //   console.log('📩 Received Waha Event:', event, new Date().toDateString());
      //   if(!payload._data.Info?.SenderAlt) res.sendStatus(500);

      //   const rawSender = payload._data.Info?.SenderAlt ? payload._data.Info.SenderAlt.split(':')[0]: "3"
      //   const sender = rawSender.includes('@') ? rawSender.split('@')[0]: rawSender;

      //   const vote = payload._data.Votes[0]


      //   const isConfirmed = vote === CONFIR_ORDER
      //   const isCancel = vote === CANCEL_ORDER
      //   // if(!isConfirmed && !isCancel) return 
      //   console.log(isConfirmed, "poll selection", sender)
      //   const tgasResp =  await axios.post(`http://localhost:${process.env.SHOPIFY_APP_PORT}/api/update_tags`, {
      //       phone: sender,// The @lid or @c.us ID
      //       tag: isConfirmed ? 0 : 1
      //     }, {
      //       headers: { 'X-Api-Secret': process.env.INTERNAL_SECRET_KEY }
      //   });
      // }
      res.sendStatus(200);
  } catch(err) {
    console.log(err.message)
    res.sendStatus(500);

  }
});

app.get('/retry-failed-jobs', (req, res) => {
    res.json({ status: 'ok', timestamp: new Date() });
});

app.listen(4100, () => console.log('🚀 Proxy Server & Worker running on port 4100'));