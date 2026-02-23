# WatzDB Blog Client

This is a sample blog application that uses WatzDB as its backend. It's built with React, Bulma, and interacts with the WatzDB REST API provided by `watzup`.

## Features
- **Create Post**: Add new blog posts with title, author, content, and tags.
- **List Posts**: View a list of all existing posts.
- **Read Post**: Read the full content of a blog post.
- **Key-Value Storage**: Demonstrates how to map structured data (a blog post) to a flat key-value store using specific prefixes and suffixes.

## How it Works
The application uses a key naming scheme as follows:
- Prefix: `YYYYMMDDID` (10 characters)
- Suffixes: `_title`, `_content`, `_author`, `_tags`, `_published`, `_updated`, `_comments`

When a post is created, it's stored as multiple key-value pairs in WatzDB.
When listing posts, it scans for keys and groups them by their 10-character prefix to reconstruct the blog post objects.

## Usage
1. Ensure a WatzDB cluster is running and `watzup` is accessible.
2. The `watzup` REST API must be listening (default port 8081).
3. Open `index.html` in your web browser.
4. If `watzup` is running on a different host or port, update the `API_BASE` constant in `index.html`.

## Prerequisites
No installation is required. This application uses React and Bulma from CDNs.
However, it requires a modern web browser and a connection to a `watzup` instance with CORS enabled.
