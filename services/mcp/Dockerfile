# Built with the services/ folder as context, so the shared code is included.
# Uses its own package.json: only this image carries the MCP SDK.
FROM node:26-slim
WORKDIR /app
COPY mcp/package.json mcp/package-lock.json ./
RUN npm ci --omit=dev
COPY shared ./shared
COPY mcp/src ./mcp/src
USER node
CMD ["node", "mcp/src/server.ts"]
