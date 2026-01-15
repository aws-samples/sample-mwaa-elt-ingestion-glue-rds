#!/bin/bash
# Build Lambda layer with psycopg2 for database setup Lambda

set -e

echo "Building Lambda layer with psycopg2 for AWS Lambda (Linux x86_64)..."

# Create layer directory
LAYER_DIR="lambda-layer"
rm -rf $LAYER_DIR
mkdir -p $LAYER_DIR/python

# Check if Docker is available and running
if command -v docker &> /dev/null && docker info &> /dev/null; then
    echo "Using Docker to build for Lambda runtime..."
    
    # Build using Docker with Amazon Linux 2 (matches Lambda runtime)
    # Use --entrypoint to override the default Lambda entrypoint
    # Use --platform to force x86_64 architecture (Lambda default)
    docker run --rm \
        --platform linux/amd64 \
        --entrypoint /bin/bash \
        -v "$(pwd)/lambda:/var/task/lambda:ro" \
        -v "$(pwd)/$LAYER_DIR:/var/task/$LAYER_DIR" \
        public.ecr.aws/lambda/python:3.14 \
        -c "pip install -r /var/task/lambda/requirements.txt -t /var/task/$LAYER_DIR/python/"
    
    echo "✓ Lambda layer built with Docker: $LAYER_DIR/"
else
    if command -v docker &> /dev/null; then
        echo "$(tput setaf 3)Warning: Docker found but not running. Please start Docker.$(tput sgr0)"
    else
        echo "$(tput setaf 3)Warning: Docker not found.$(tput sgr0)"
    fi
    echo "$(tput setaf 3)Building for current platform - may not work on Lambda.$(tput sgr0)"
    echo ""
    
    # Fallback: Try platform-specific install first, then current platform
    if pip install -r lambda/requirements.txt -t $LAYER_DIR/python/ \
        --platform manylinux2014_x86_64 \
        --only-binary=:all: \
        --python-version 3.14 \
        --implementation cp 2>/dev/null; then
        echo "✓ Lambda layer built for Linux x86_64: $LAYER_DIR/"
    else
        echo "$(tput setaf 3)Platform-specific build failed, using current platform...$(tput sgr0)"
        pip install -r lambda/requirements.txt -t $LAYER_DIR/python/
        echo "✓ Lambda layer built: $LAYER_DIR/"
        echo "$(tput setaf 1)WARNING: This may not work on Lambda. Install and start Docker, then rebuild.$(tput sgr0)"
    fi
fi

echo "Note: This layer will be automatically deployed with CDK"
