# ToonForge — Backend Architecture & API

## Stack técnico

```
Frontend  → HTML/CSS/JS puro (o Next.js para producción)
Backend   → Node.js + Express
Base de datos → PostgreSQL (via Prisma ORM)
Storage   → Cloudflare R2 (compatible con S3)
Queue     → BullMQ + Redis (para jobs de video)
IA        → API desacoplada (Claude / GPT-4o / Replicate / ElevenLabs)
```

---

## Estructura del proyecto

```
toonforge/
├── frontend/
│   └── index.html              ← App completa (este archivo)
│
├── backend/
│   ├── src/
│   │   ├── index.js            ← Entry point Express
│   │   ├── routes/
│   │   │   ├── videos.js       ← CRUD de videos
│   │   │   ├── generate.js     ← Pipeline de generación
│   │   │   └── auth.js         ← JWT auth
│   │   ├── services/
│   │   │   ├── scriptService.js   ← Claude / GPT-4o
│   │   │   ├── imageService.js    ← Replicate / Flux / DALL-E
│   │   │   ├── audioService.js    ← ElevenLabs / Edge TTS
│   │   │   ├── musicService.js    ← Suno / Udio / local
│   │   │   └── renderService.js   ← FFmpeg compositor
│   │   ├── workers/
│   │   │   └── videoWorker.js  ← BullMQ job processor
│   │   └── lib/
│   │       ├── db.js           ← Prisma client
│   │       ├── storage.js      ← R2 / S3 upload
│   │       └── queue.js        ← BullMQ setup
│   ├── prisma/
│   │   └── schema.prisma
│   └── package.json
│
└── docker-compose.yml
```

---

## Backend: src/index.js

```javascript
const express = require('express');
const cors = require('cors');
const { videoRoutes } = require('./routes/videos');
const { generateRoutes } = require('./routes/generate');
const { authRoutes } = require('./routes/auth');

const app = express();
app.use(cors());
app.use(express.json());

app.use('/api/auth',    authRoutes);
app.use('/api/videos',  videoRoutes);
app.use('/api/generate', generateRoutes);

app.listen(3001, () => console.log('ToonForge API running on :3001'));
```

---

## Pipeline de generación: routes/generate.js

```javascript
const { Router } = require('express');
const { Queue } = require('bullmq');
const router = Router();
const videoQueue = new Queue('video-generation');

// POST /api/generate
router.post('/', async (req, res) => {
  const { story, config, userId } = req.body;

  // Crear job en la cola
  const job = await videoQueue.add('generate-video', {
    story: story || null,   // null = IA inventa la historia
    config,
    userId,
  });

  res.json({ jobId: job.id, status: 'queued' });
});

// GET /api/generate/:jobId — polling de estado
router.get('/:jobId', async (req, res) => {
  const job = await videoQueue.getJob(req.params.jobId);
  if (!job) return res.status(404).json({ error: 'Job not found' });

  const state = await job.getState();
  res.json({
    jobId: job.id,
    status: state,
    progress: job.progress,
    result: state === 'completed' ? job.returnvalue : null,
  });
});

module.exports = { generateRoutes: router };
```

---

## Worker de video: workers/videoWorker.js

```javascript
const { Worker } = require('bullmq');
const { generateScript }  = require('../services/scriptService');
const { generateImages }  = require('../services/imageService');
const { generateAudio }   = require('../services/audioService');
const { generateMusic }   = require('../services/musicService');
const { renderVideo }     = require('../services/renderService');
const { uploadToStorage } = require('../lib/storage');
const { prisma }          = require('../lib/db');

const worker = new Worker('video-generation', async (job) => {
  const { story, config, userId } = job.data;

  await job.updateProgress(10);

  // 1. Guión con IA
  const script = await generateScript(story, config);
  await job.updateProgress(25);

  // 2. Imágenes para cada escena
  const images = await generateImages(script.escenas, config.style);
  await job.updateProgress(50);

  // 3. Voces
  const voices = await generateAudio(script, config.narrator, config.lang);
  await job.updateProgress(65);

  // 4. Música
  const music = await generateMusic(script.musica_descripcion);
  await job.updateProgress(75);

  // 5. Composición final con FFmpeg
  const videoPath = await renderVideo({ script, images, voices, music });
  await job.updateProgress(90);

  // 6. Subir a R2/S3
  const videoUrl = await uploadToStorage(videoPath, `videos/${userId}/${job.id}.mp4`);
  await job.updateProgress(98);

  // 7. Guardar en BD
  const video = await prisma.video.create({
    data: {
      userId,
      title: script.titulo,
      url: videoUrl,
      script: script,
      config: config,
      duration: config.duration,
    }
  });

  await job.updateProgress(100);
  return { videoId: video.id, videoUrl, script };
});

worker.on('completed', job => console.log(`Job ${job.id} completado`));
worker.on('failed', (job, err) => console.error(`Job ${job.id} falló: ${err.message}`));
```

---

## Servicio de guión: services/scriptService.js

```javascript
const Anthropic = require('@anthropic-ai/sdk');
const client = new Anthropic();

async function generateScript(story, config) {
  const isAutomatic = !story;
  const storyPrompt = isAutomatic
    ? 'Inventa una historia completamente original y creativa con personajes animales caricaturescos.'
    : `Historia del usuario: "${story}"`;

  const msg = await client.messages.create({
    model: 'claude-opus-4-5',
    max_tokens: 2000,
    system: `Eres un guionista experto en caricaturas infantiles tipo Pixar/DreamWorks.
Crea contenido 100% apto para niños: alegre, divertido, con humor inocente y caricaturesco.
SIEMPRE responde en JSON válido, sin texto extra.`,
    messages: [{
      role: 'user',
      content: `${storyPrompt}
Configuración: idioma=${config.lang}, estilo=${config.style}, humor=${config.humor}
Duración: ${config.duration}

Devuelve un JSON completo con: titulo, personajes, escenas(5), musica_descripcion, 
prompt_imagen_principal, prompts_escenas, etiquetas.`,
    }],
  });

  const raw = msg.content[0].text;
  return JSON.parse(raw.replace(/```json\n?|\n?```/g, '').trim());
}

module.exports = { generateScript };
```

---

## Esquema de BD: prisma/schema.prisma

```prisma
datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

generator client {
  provider = "prisma-client-js"
}

model User {
  id        String   @id @default(cuid())
  email     String   @unique
  name      String?
  plan      Plan     @default(FREE)
  credits   Int      @default(10)
  videos    Video[]
  createdAt DateTime @default(now())
}

model Video {
  id        String   @id @default(cuid())
  userId    String
  user      User     @relation(fields: [userId], references: [id])
  title     String
  url       String
  script    Json
  config    Json
  duration  String
  status    VideoStatus @default(PROCESSING)
  createdAt DateTime @default(now())

  @@index([userId])
}

enum Plan { FREE PRO ENTERPRISE }
enum VideoStatus { PROCESSING READY FAILED }
```

---

## Docker Compose

```yaml
version: '3.9'
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_DB: toonforge
      POSTGRES_USER: toonforge
      POSTGRES_PASSWORD: secret
    ports: ["5432:5432"]
    volumes: [postgres_data:/var/lib/postgresql/data]

  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]

  api:
    build: ./backend
    ports: ["3001:3001"]
    environment:
      DATABASE_URL: postgresql://toonforge:secret@postgres:5432/toonforge
      REDIS_URL: redis://redis:6379
      ANTHROPIC_API_KEY: ${ANTHROPIC_API_KEY}
      ELEVENLABS_API_KEY: ${ELEVENLABS_API_KEY}
      REPLICATE_API_TOKEN: ${REPLICATE_API_TOKEN}
      R2_BUCKET: ${R2_BUCKET}
      R2_ACCOUNT_ID: ${R2_ACCOUNT_ID}
      R2_ACCESS_KEY: ${R2_ACCESS_KEY}
      R2_SECRET_KEY: ${R2_SECRET_KEY}
    depends_on: [postgres, redis]

volumes:
  postgres_data:
```

---

## APIs de IA recomendadas

| Tarea               | API primaria         | Alternativa           |
|--------------------|---------------------|----------------------|
| Guión              | Claude (Anthropic)  | GPT-4o               |
| Imágenes/escenas   | Flux Pro (Replicate)| DALL-E 3, Midjourney |
| Voces TTS          | ElevenLabs          | Edge-TTS (gratis)    |
| Música             | Suno v4 API         | Udio, Meta MusicGen  |
| Lip-sync           | Wav2Lip (Replicate) | HeyGen API           |
| Composición video  | FFmpeg              | Remotion (React)     |

---

## Variables de entorno (.env)

```
DATABASE_URL=postgresql://...
REDIS_URL=redis://...
ANTHROPIC_API_KEY=sk-ant-...
ELEVENLABS_API_KEY=...
REPLICATE_API_TOKEN=...
R2_ACCOUNT_ID=...
R2_ACCESS_KEY=...
R2_SECRET_KEY=...
R2_BUCKET=toonforge-videos
JWT_SECRET=...
NEXT_PUBLIC_API_URL=https://api.toonforge.app
```

---

## Instalación rápida

```bash
# 1. Clonar y entrar al proyecto
git clone https://github.com/tu-usuario/toonforge
cd toonforge/backend

# 2. Instalar dependencias
npm install

# 3. Iniciar servicios con Docker
docker-compose up -d postgres redis

# 4. Migrar base de datos
npx prisma migrate dev --name init

# 5. Iniciar servidor y worker
npm run dev          # API en :3001
npm run worker       # Worker en segundo plano
```

---

## Créditos de IA estimados por video

| Servicio         | Costo aprox por video |
|-----------------|----------------------|
| Claude (guión)  | ~$0.01               |
| Flux (imágenes) | ~$0.25 (5 escenas)   |
| ElevenLabs      | ~$0.10               |
| Suno (música)   | ~$0.05               |
| **Total**       | **~$0.41 por video** |
