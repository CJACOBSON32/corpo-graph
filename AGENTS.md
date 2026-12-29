# Project Context Configuration

The `context/` directory holds the project's system prompt and on-demand reference documentation.

## System Prompt (Always Active)

If your agent runtime does not automatically inline the reference below, read `context/system_prompt.txt` before doing any work in this repository and follow it as the project system prompt.

@[system_prompt](context/system_prompt.txt)

## On-Demand Reference Context

Do **not** load these files up front; read them on demand when relevant to the current task:

- `context/architecture.md` — Full database schema, source-to-table mapping, endpoint URLs, field names, and parsing pitfalls. Read before answering coding, schema, or data-source questions.
- `context/ownership_graph_database_erd.html` — Entity-Relationship Diagram (ERD) of the ownership graph database. Read when inspecting or modifying table relationships and schema layout.
