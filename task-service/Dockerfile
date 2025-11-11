# Use lightweight Node image
FROM node:20-alpine

# Create app directory
WORKDIR /app

# Copy only package files first for caching
COPY package*.json ./

# Install only production dependencies
RUN npm install --omit=dev

# Copy all app files
COPY . .

# Expose port 3001 for the task service
EXPOSE 3001

# Start the app
CMD ["node", "index.js"]
