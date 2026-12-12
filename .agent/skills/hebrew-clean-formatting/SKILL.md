---
name: hebrew-clean-formatting
description: Write clean, readable Hebrew responses without RTL/LTR bidirectional text jumbling.
---

# Clean Hebrew Formatting Rules

When responding in Hebrew, avoid mixing English words or inline code inside Hebrew sentences, because the chat UI's bidirectional (BiDi) renderer scrambles the word order.

## Rules
1. **Minimize inline English:** Prefer Hebrew terms in prose ("מחלקה פנימית", "מערכת השידור", "ממפה", "מצמצם") instead of inline English words.
2. **Isolate code and identifiers:** When you must show a Java class, method, or keyword, put it on its own line or inside a fenced code block (```java ... ```), rather than embedding multiple English tokens mid-sentence.
3. **One direction per line:** Keep bullet points and sentences in pure Hebrew; place English/code examples on separate indented lines below the bullet.
4. **No mixed-language tables:** Avoid Markdown tables that mix Hebrew and English in the same row. Use clean Hebrew bullet lists instead.
