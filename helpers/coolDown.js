async function isBotInSleepMode(messageType, redis) {
    const isNow = new Date();
    const now = new Date(isNow.toLocaleString("en-US", {timeZone: "Asia/Karachi"}));
    const hour = now.getHours();
    const minute = now.getMinutes();
    const currentTimeInMinutes = hour * 60 + minute;

    const dateKey = `break_done:${now.toISOString().split('T')[0]}`;
    const breakUntil = await redis.get("bot_break_until");
    if (breakUntil) {
        const remainingMs = parseInt(breakUntil) - Date.now();
        if (remainingMs > 0) {
            console.log(`☕ Global Break Active: Delaying for ${Math.floor(remainingMs / 60000)} mins`);
            return remainingMs;
        }
    }

    // --- 2. NIGHT SLEEP MODE (10 PM - 10 AM Randomized) ---
    const sleepStart = Math.floor(Math.random() * (1439 - 1320 + 1) + 1320);
    const sleepEnd = Math.floor(Math.random() * (600 - 480 + 1) + 480);
    
    if (currentTimeInMinutes >= sleepStart || currentTimeInMinutes <= sleepEnd) {
        let minutesToWait = (currentTimeInMinutes >= sleepStart) 
            ? (1440 - currentTimeInMinutes + sleepEnd) 
            : (sleepEnd - currentTimeInMinutes);
        
        const staggerMinutes = Math.floor(Math.random() * 45); 
        const totalWait = minutesToWait + staggerMinutes;

        console.log(`💤 Night Mode: Wake up in ${minutesToWait}m + ${staggerMinutes}m stagger`);
        return totalWait * 60000;
    }

    // --- 3. RANDOM DAYTIME BREAK TRIGGER ---
    const alreadyHadBreak = await redis.get(dateKey);
    if (!alreadyHadBreak && Math.random() < 0.10) {
    // if (Math.random() < 0.10) {

        const breakDurationMs = Math.floor(Math.random() * (50 - 30 + 1) + 30) * 60000;

        await redis.set(dateKey, "true", "EX", 86400); 
        // Set lock in Redis so other requests see it
        await redis.set("bot_break_until", Date.now() + breakDurationMs, "PX", breakDurationMs);
        
        console.log(`☕ NEW Random Break Started: Delaying ${breakDurationMs / 60000} mins`);
        return breakDurationMs;
    }

    // --- 4. MESSAGE TYPE SPECIFIC DELAYS ---
    if (messageType === 'MESSAGE_TYPE_TEXT') {

      const extraDelay = Math.floor(Math.random() * (80000 - 30000 + 1) + 30000); 
      console.log(`[Queue] TEXT: Adding ${extraDelay / 60000}m delay.`);
      return extraDelay;
    } else if (messageType === 'MESSAGE_TYPE_POLL') {
      const extraDelay = Math.floor(Math.random() * (80000 - 30000 + 1) + 30000);
      console.log(`[Queue] POLL: Adding ${extraDelay / 1000}s delay.`);
      return extraDelay;
    } 

    return Math.floor(Math.random() * (60000 - 30000 + 1) + 30000);
}

module.exports = { isBotInSleepMode };