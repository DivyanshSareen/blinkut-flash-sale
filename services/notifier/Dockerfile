# Built with the services/ folder as context, so the shared code is included.
FROM node:26-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY shared ./shared
COPY notifier ./notifier
USER node
CMD ["node", "notifier/src/notifier.ts"]
