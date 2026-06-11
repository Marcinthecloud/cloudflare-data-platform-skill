# Cloudflare Data Platform Skill

Prescriptive instructions that teach AI coding agents how to build on Cloudflare's serverless data platform — **Pipelines** (streaming ingest), **R2 Data Catalog** (managed Iceberg catalog), and **R2 SQL** (distributed query engine).

Give your LLM this skill and it will be able to provision infrastructure, create end-to-end data pipelines, load data, and write queries.

## What's Covered

- Decision tree for choosing the right architecture
- Infrastructure setup (R2 bucket, Data Catalog, compaction)
- Streaming ingest with Pipelines (CLI, REST API, Worker bindings, Terraform)
- Logpush integration (Pipelines as a native Logpush destination)
- Batch data management with PySpark + Iceberg
- Batch data management with PyIceberg
- Querying with R2 SQL (JOINs, subqueries, UNION/INTERSECT/EXCEPT, JSON functions)
- Full R2 SQL reference (173+ scalar functions, 33 aggregates, complex types)
- Worker patterns for dashboards and collectors
- Table maintenance and compaction (auto data file cleanup)
- Observability and monitoring (Pipelines + R2 Data Catalog GraphQL Analytics)
- End-to-end architecture patterns (including Cloudflare logs analytics)
- Pricing for all three products
- Critical gotchas that prevent common failures

## Installation

### OpenCode (Recommended)

[OpenCode](https://opencode.ai) discovers skills automatically from your project or global config directory.

**Option A: Global install (available in all projects)**

```bash
# Clone into the global OpenCode skills directory
mkdir -p ~/.config/opencode/skills
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  ~/.config/opencode/skills/cloudflare-data-platform-skill
```

**Option B: Per-project install**

```bash
# Clone into your project's .opencode/skills directory
mkdir -p .opencode/skills
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  .opencode/skills/cloudflare-data-platform-skill
```

OpenCode will list the skill as available. When your task involves Cloudflare data infrastructure, the agent loads it automatically via the `skill` tool.

To verify it's detected, look for `cloudflare-data-platform-skill` in the skill tool's available skills list.

> OpenCode also supports the `.claude/skills/` and `.agents/skills/` paths. See the [Agent Skills docs](https://opencode.ai/docs/skills/) for details.

---

### Claude Code

Claude Code discovers skills from the `.claude/skills/` directory.

**Global install:**

```bash
mkdir -p ~/.claude/skills
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  ~/.claude/skills/cloudflare-data-platform-skill
```

**Per-project install:**

```bash
mkdir -p .claude/skills
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  .claude/skills/cloudflare-data-platform-skill
```

---

### Cursor

Cursor uses project rules to provide context to the AI. You can reference the skill file directly.

**Option A: Add as a project rule file**

```bash
# Clone the repo somewhere accessible
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  .cursor/skills/cloudflare-data-platform-skill
```

Then create or edit `.cursor/rules/cloudflare.mdc`:

```markdown
---
description: Cloudflare data platform instructions
globs:
alwaysApply: false
---

@file .cursor/skills/cloudflare-data-platform-skill/SKILL.md
```

**Option B: Add to your User Rules**

Go to **Cursor Settings > Rules > User Rules** and add:

```
When working with Cloudflare Pipelines, R2 Data Catalog, or R2 SQL,
read the file at .cursor/skills/cloudflare-data-platform-skill/SKILL.md
and follow its instructions exactly.
```

---

### Windsurf

Windsurf uses a global rules file and cascade instructions.

```bash
# Clone the repo
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  ~/.windsurf/skills/cloudflare-data-platform-skill
```

Add to your `.windsurfrules` or global Windsurf rules:

```
When working with Cloudflare data infrastructure (Pipelines, R2 Data Catalog,
R2 SQL, or Iceberg tables), read the file at
~/.windsurf/skills/cloudflare-data-platform-skill/SKILL.md
and follow its instructions exactly.
```

---

### GitHub Copilot

Copilot supports custom instructions via `.github/copilot-instructions.md`.

```bash
# Clone into your project
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  .github/skills/cloudflare-data-platform-skill
```

Then add to `.github/copilot-instructions.md`:

```markdown
When working with Cloudflare Pipelines, R2 Data Catalog, R2 SQL, or Apache
Iceberg on Cloudflare, refer to the instructions in
.github/skills/cloudflare-data-platform-skill/SKILL.md and follow them exactly.
```

---

### Cline / Roo Code

These VS Code extensions support custom instructions files.

```bash
git clone https://github.com/Marcinthecloud/cloudflare-data-platform-skill.git \
  .cline/skills/cloudflare-data-platform-skill
```

Add to `.clinerules` or `.roo/rules/cloudflare.md`:

```
When working with Cloudflare data infrastructure, read and follow the
instructions in .cline/skills/cloudflare-data-platform-skill/SKILL.md
```

---

### Any LLM (Generic)

If your tool supports custom system prompts or context files, you can include the skill content directly.

```bash
# Download the raw skill file
curl -sL https://raw.githubusercontent.com/Marcinthecloud/cloudflare-data-platform-skill/main/SKILL.md \
  -o cloudflare-data-platform-skill.md
```

Then either:
- Paste it into your system prompt or custom instructions
- Reference it as a context file in your tool's configuration
- Use it as a project-level instruction document

## Keeping Up to Date

The skill is versioned in this repo. To update:

```bash
cd <path-to-your-clone>
git pull origin main
```

If you cloned into a skills directory (e.g., `~/.config/opencode/skills/cloudflare-data-platform-skill`), a `git pull` is all you need.

## Prerequisites

To use the Cloudflare data platform, you need:

1. A Cloudflare account with an R2 subscription
2. An R2 API token with appropriate permissions (see the skill for details)
3. Node.js 16.17+ for wrangler CLI operations
4. Python 3.8+ for PySpark or PyIceberg workflows
