# Majlis — watch together
 
Watch the same video at the same moment with friends anywhere, and talk with voice or video while you watch.
 
## What it does
- **Rooms with an invite link.** Start a room, tap **Invite**, send it on WhatsApp. Friends tap it, type a name and join. Up to 8 people per room. The start page offers **Back to room …** so you always land in the same room.
- **Everyone watches the same moment.** The person who opens the room is the host 👑 and everyone stays matched to the host's player. If someone leaves, the movie pauses for everyone. If someone's video is stuck loading, everyone waits for them, then it starts again together. If the host leaves, the next person becomes host.
- **Who controls it.** By default anyone can play, pause or skip. The host can tap **More options → 🔒 Only you (host) control** to lock it.
- **What you can watch:**
  - YouTube: paste a link, or **type words to search YouTube** right in the link box
  - **Up next:** YouTube suggestions under the video. Tap one and it plays for everyone. With **Autoplay on**, the next one starts by itself when a video ends. Suggestions clicked inside the YouTube player also play for everyone.
  - Direct video links (`.mp4`, `.webm`, `.m3u8` streams) and web pages that have a video inside
  - A video file on your device: everyone picks their own copy of the same file
  - Anything else (Netflix, Shahid and other locked apps): use **Share screen** from a computer
- **Whole playlists and series:** paste a YouTube playlist link (or several links at once) and every episode goes into the queue in order, then plays one after another for everyone.
- **Queue and Watch again:** **Add to queue** starts straight away if nothing is playing; otherwise it plays next. **Play next ⏭** skips ahead, **Clear** empties it. Your last links show as **Watch again** buttons.
- **Watching on a phone:** turn the phone sideways for full screen. **Pop out video** keeps a video link or file playing in a small window when you leave the app. Leaving the app doesn't pause anyone; coming back puts you at the right moment.
- **Talk during the movie:** mic, camera, speaker, a volume slider per person. **Quieter when friends talk** lowers the movie while someone speaks.
- **Chat and reactions** float over the video, plus "joined", "left" and "stepped out of the app" notes.
- **Built for long nights:** reconnects by itself after a network drop, a sleeping phone or a server restart, and keeps the screen awake while playing.
## Put it online for free (Render.com, about 10 minutes)
Mic and camera only work on an `https://` address, so it must be hosted. Render gives you one free.
 
1. Create a free account at **github.com**. Make a new repository called `majlis` and upload the files from this folder (`server.js`, `index.html`, `package.json`, `README.md`).
2. Create a free account at **render.com** and sign in with GitHub.
3. Click **New → Web Service** and pick the `majlis` repository.
4. Fill in: Runtime **Node**, Build command **`npm install`**, Start command **`node server.js`**, Instance type **Free**.
5. Click **Create Web Service**. After a few minutes you get a link like `https://majlis-xxxx.onrender.com`. That's your site.
Free plan note: the site sleeps after 15 minutes with nobody on it, and the first visit after that takes about 50 seconds. To keep it awake for free, create a monitor at **uptimerobot.com** that opens `https://your-site.onrender.com/health` every 5 minutes.
 
After changing files on GitHub, open Render → your service → **Manual Deploy → Deploy latest commit** (or turn on **Auto-Deploy** in Settings so it updates by itself).
 
## If a friend can't hear or see the others
Most home and mobile networks connect directly. A few strict networks (some offices, some mobile carriers) need a relay called a TURN server. You can get a free one (for example from metered.ca, which has a free monthly allowance), then add these in Render → your service → **Environment**:
 
- `TURN_URL` — e.g. `turn:global.relay.metered.ca:80,turns:global.relay.metered.ca:443?transport=tcp`
- `TURN_USERNAME`
- `TURN_CREDENTIAL`
Video sync and chat always work, even when the call can't connect.
 
## Good to know
- Netflix, Shahid, Disney+ and similar apps block screen sharing of their videos (you'll see a black screen). For those, each person can play it in their own app and use the call and chat here.
- Calls connect each person directly to every other person, so it works best with up to 6–8 people.
- **Use headphones** (earbuds are fine). Without them, your mic picks up the movie from your speakers and friends hear it twice. On iPhone, headphones also keep the movie at full volume while the mic is on.
- Phones may pause the mic while you're in another app; it comes back when you return.
- YouTube search and Up next read YouTube's own pages. If YouTube ever stops answering, those lists hide and pasting links still works.
- Room data is kept in memory only. Nothing is stored after everyone leaves.
## Run it on your own computer
Install Node.js 18 or newer, then in this folder run:
 
```
node server.js
```
 
Open http://localhost:3000. There are no packages to install.
 
Optional settings: `PORT` (default 3000), `MAX_PEERS` (default 8).
 
 
