FROM mcr.microsoft.com/dotnet/sdk:8.0

# Install necessary tools
RUN apt-get update && apt-get install -y \
    curl \
    jq \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -m -s /bin/bash vscode
USER vscode
WORKDIR /home/vscode

# Create workspace directory
RUN mkdir -p /home/vscode/workspace
WORKDIR /home/vscode/workspace
