const { Worker } = require('bullmq');
const axios = require('axios');
const { WAHA_HEADERS, WAHA_BASE_API } = require('./utils/constants');

// Helper for human-like typing delay
const sleep = (ms) => new Promise(res => setTimeout(res, ms));

const schedulerWorker = new Worker('scheduler-wapi-service', async (job) => {
  const { message_body, shop_payload, callback_url } = job.data;
  const { chatId, session, messageType } = message_body;

  console.log(`[Scheduler] Processing job ${job.id} for ${shop_payload.shop}`);

  try {
    // 1. Start "Typing..." status
    await axios.post(`${WAHA_BASE_API}/operations/status/typing`, 
      { chatId, session, presence: 'composing' }, 
      { headers: WAHA_HEADERS }
    ).catch(() => {});

    // 2. Random Jitter (15-30s for bulk to be slightly faster but safe)
    const jitter = Math.floor(Math.random() * (30000 - 15000 + 1) + 15000);
    await sleep(jitter);

    // 3. Format Chat ID
    let finalChatId = chatId.includes('@') ? chatId : `${chatId}@c.us`;
    
    // 4. Send Message (Example for Text)
    const endpoint = messageType === 'poll' ? '/sendPoll' : '/sendText';
    const response = await axios.post(`${WAHA_BASE_API}${endpoint}`, {
      ...message_body,
      chatId: finalChatId
    }, { headers: WAHA_HEADERS });

    // 5. Stop Typing
    await axios.post(`${WAHA_BASE_API}/operations/status/typing`, 
      { chatId, session, presence: 'available' }, 
      { headers: WAHA_HEADERS }
    ).catch(() => {});

    // 6. Optional Callback to Next.js
    if (callback_url) {
      await axios.post(callback_url, { 
        status: 'sent', 
        jobId: job.id, 
        shop: shop_payload.shop 
      }).catch(() => {});
    }

    return { success: true, messageId: response.data.id };

  } catch (error) {
    console.error(`❌ Scheduler Error for ${job.id}:`, error.message);
    
    if (callback_url) {
      await axios.post(callback_url, { status: 'failed', error: error.message });
    }
    throw error; // Let BullMQ handle retries if configured
  }
}, {
  connection: { host: '127.0.0.1', port: 6379 },
  concurrency: 10, // Process 10 messages at a time globally
  limiter: {
    max: 1,
    duration: 20000, // Wait 20 seconds between messages for the SAME shop
    groupKey: 'groupKey' 
  }
});

schedulerWorker.on('completed', (job) => console.log(`✅ Bulk message ${job.id} delivered`));
schedulerWorker.on('failed', (job, err) => console.log(`❌ Bulk message ${job.id} failed: ${err.message}`));