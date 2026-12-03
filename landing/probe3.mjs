import { chromium } from 'playwright-core'
const browser = await chromium.launch({ executablePath: '/usr/bin/chromium' })
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
await page.goto('http://127.0.0.1:5173/#hero-demo', { waitUntil: 'networkidle' })
await page.waitForTimeout(800)
const out = await page.evaluate(() => {
  const chat = document.querySelector('#hero-demo .dc-chat').getBoundingClientRect()
  const embed = document.querySelector('#hero-demo .dc-embed').getBoundingClientRect()
  return { chat: { l: chat.left, r: chat.right, b: chat.bottom, top: chat.top }, embed: { l: embed.left, r: embed.right, b: embed.bottom, top: embed.top } }
})
console.log(JSON.stringify(out))
await browser.close()
