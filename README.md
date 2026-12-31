# Kafka incident assistant

When an order fails in an integration, this assistant finds the likely cause in the team's runbooks, suggests a fix, and replays the message after a person agrees.

![Review page with failed orders, their cause and the suggested next step](docs/review-page.png)

**Demo, 74 seconds.** It runs in demo mode, without a Kafka server and without an AI model.

https://github.com/user-attachments/assets/86f8eff5-e332-4228-bc45-3d954d758950

## The problem

In most Kafka integrations, a message that cannot be processed goes to a dead letter topic. Someone then reads the error, searches old notes for the cause, corrects the message by hand and sends it again. It is slow, and it depends on the few people who have seen the error before.

## Who can use it

| Situation | What the assistant does |
| --- | --- |
| A support team looks after many interfaces | Shows cause and next step together, so fewer cases need a specialist |
| A bank or insurer must control every correction | Suggests, but changes nothing until a person confirms |
| A new colleague joins the on-call rota | Puts the team's experience next to the error |
| A target system was down for an hour | Shows which messages can simply be sent again |

## What it does

```mermaid
flowchart LR
    S[Order system] --> O[(Kafka: orders)]
    O --> B[Order booking]
    B -->|booked| E[(ERP)]
    B -->|failed| D[(Kafka: dead letters)]
    D --> A[Assistant]
    K[(Runbooks in Qdrant)] --> A
    M[AI model, optional] --> A
    A --> P[Review page]
    P -->|a person decides| O
```

1. An order that cannot be booked moves to the dead letter topic with its error.
2. The assistant searches 16 runbooks in a vector database for the closest match.
3. If an AI model is configured, it reads the runbooks found and proposes a cause and a corrected value. Without one, the best search match is shown.
4. Ordinary code checks the proposal, including a dry run of the corrected order.
5. A person replays, corrects, discards or hands over the message.

## Try it

**In the browser, nothing to install.** [![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/srikanthvangari-ai/kafka-incident-assistant)

You need a free GitHub account. Select Create codespace and wait about four minutes. If you are asked, trust the folder. The demo then starts by itself, and the message "Open in Browser" leads to the page. It runs without Kafka. To use a real Kafka there, stop the demo with Ctrl+C and run the two commands under "With Kafka".

**On your own computer, without Kafka or Docker.** Needs Python 3.11 or newer.

```
python -m venv .venv
.venv\Scripts\activate            (Windows)
source .venv/bin/activate         (Mac or Linux)
pip install -r requirements.txt
python -m app.main demo
```

Open http://127.0.0.1:8080. Twelve made-up orders are sent, and nine of them fail in different ways.

**With Kafka.** Needs Docker.

```
docker compose up --build -d
python -m app.main samples
```

**With an AI model.** Copy `.env.example` to `.env` and fill in the three `LLM_` lines. Any service with an OpenAI-style chat API works, including Mistral, or Ollama on your own computer. Docker reads the same file.

## Results

`python -m evals.run` tests 28 error messages written in the style of different products, such as SAP, Oracle, IBM MQ and Java. The settings were chosen on 29 other messages.

| Setup | Right runbook first | Right runbook in top three | Unknown errors left to a person |
| --- | --- | --- | --- |
| Word-based search, no AI model | 19 of 24 | 21 of 24 | 2 of 4 |

The misses show the limit of matching words. "Daily API call allowance used up" means the same as "quota exceeded", but shares almost no words with it. Search with a language model (`EMBEDDER=fastembed`) is built in to address this. The GitHub workflow compares both and prints the numbers in its summary.

## Tests

`python -m pytest` runs 28 tests. Three of them send messages through a Kafka connection, using the small test broker inside the Kafka client library. The GitHub workflow runs the same tests again against Apache Kafka.

## Use it for your own integration

1. Replace the files in `knowledge/` with your own runbooks. Keep the same headings. Most of the value comes from these.
2. Put your own message rules in `validate` in `app/orders.py`.
3. List the fields that may be corrected in `PATCHABLE` in `app/assistant.py` and in `FIELDS` in `app/page.html`, and personal data in `PERSONAL`.
4. Replace `DemoErp` with a client for your own system. It must accept the same message twice without booking it twice.
5. Write 20 to 50 real error messages in `evals/cases.json` and run `python -m evals.run`.

If your integration already writes to a dead letter topic, skip step 4: remove the `ORDERS` job from `start_workers` in `app/main.py`, set your topic names in `app/orders.py`, and put the error text in a header named `error`.

## Read more

[How it works and why](docs/design.md): the design decisions, what happens when something breaks, and how to connect another message broker.

This is a personal project. All orders, customers and runbooks are made up.
