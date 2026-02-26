const CANCEL_ORDER = '📞 Need Confirmation Call Before Dispatch'
const MESSAGE_TYPE_POLL = 'MESSAGE_TYPE_POLL'
const MESSAGE_TYPE_TEXT = 'MESSAGE_TYPE_TEXT'
const WAHA_API_KEY = process.env.WAHA_API_KEY

const WAHA_BASE_API = process.env.WAHA_URL
const WAHA_HEADERS = { 
      'Content-Type': 'application/json',
      'X-Api-Key': WAHA_API_KEY
}
const WAHA_WS_URL = `ws://localhost:4000/ws?x-api-key=${WAHA_API_KEY}&session=*&events=*`;
module.exports = {CONFIR_ORDER, CANCEL_ORDER, WAHA_HEADERS, WAHA_BASE_API, MESSAGE_TYPE_POLL, MESSAGE_TYPE_TEXT, WAHA_WS_URL}