import asyncio
from playwright.async_api import async_playwright

async def main():
    async with async_playwright() as p:
        b = await p.chromium.launch()
        # Móvil
        ctx = await b.new_context(viewport={"width": 390, "height": 844},
                                  device_scale_factor=2, is_mobile=True, has_touch=True)
        pg = await ctx.new_page()
        errs = []
        pg.on("pageerror", lambda e: errs.append(str(e)))
        await pg.goto("http://localhost:8090/index.html", wait_until="networkidle")
        await pg.screenshot(path="/workspace/shots/mobile_lobby.png")
        await pg.fill("#name-input", "Alex")
        await pg.click("#create-btn")
        await pg.wait_for_timeout(2500)
        await pg.screenshot(path="/workspace/shots/mobile_room.png")
        await pg.click("#side-toggle")
        await pg.wait_for_timeout(700)
        await pg.screenshot(path="/workspace/shots/mobile_chat.png")
        print("MOBILE ERRORS:", errs)
        await ctx.close()

        # Desktop con dos pestañas para probar sync real
        ctx2 = await b.new_context(viewport={"width": 1440, "height": 900})
        a = await ctx2.new_page()
        await a.goto("http://localhost:8090/index.html", wait_until="networkidle")
        await a.fill("#name-input", "Alex")
        await a.click("#create-btn")
        await a.wait_for_timeout(2000)
        room = await a.evaluate("new URL(location.href).searchParams.get('room')")
        print("ROOM:", room)

        btab = await (await b.new_context(viewport={"width": 1280, "height": 800})).new_page()
        await btab.goto(f"http://localhost:8090/index.html?room={room}", wait_until="networkidle")
        await btab.fill("#name-input", "Maria")
        await btab.click("#join-btn")
        await btab.wait_for_timeout(2500)

        # A carga un video
        await a.fill("#url-input", "https://test-videos.co.uk/vids/bigbuckbunny/mp4/h264/360/Big_Buck_Bunny_360_10s_1MB.mp4")
        await a.click("#load-btn")
        await a.wait_for_timeout(3500)
        ta = await a.evaluate("document.getElementById('direct-video').currentTime")
        tb = await btab.evaluate("document.getElementById('direct-video').currentTime")
        print(f"SYNC -> A={ta:.2f}s  B={tb:.2f}s  drift={abs(ta-tb):.2f}s")

        # B manda chat
        await btab.fill("#chat-input", "Hola Alex!")
        await btab.press("#chat-input", "Enter")
        await btab.wait_for_timeout(1500)
        chat_a = await a.evaluate("document.getElementById('chat-list').innerText")
        print("CHAT EN A:", chat_a.replace("\n", " | ")[-120:])
        people_a = await a.evaluate("document.getElementById('people-count').innerText")
        print("PERSONAS EN A:", people_a)

        # B pausa y A debe pausar
        await btab.click("#play-btn")
        await btab.wait_for_timeout(1800)
        paused_a = await a.evaluate("document.getElementById('direct-video').paused")
        print("A PAUSADO TRAS PAUSA DE B:", paused_a)

        await a.screenshot(path="/workspace/shots/desktop_sync.png")
        await btab.screenshot(path="/workspace/shots/desktop_guest.png")
        await ctx2.close()
        await b.close()

asyncio.run(main())
