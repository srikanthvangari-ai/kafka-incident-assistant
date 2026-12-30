# How it works and why

## One order, step by step

1. Order O-1004 arrives with `delivery_date` set to `15/02/2027`.
2. `orders.py` refuses it: `Date '15/02/2027' does not match format YYYY-MM-DD`. It publishes the unchanged order to `orders.dead-letter`, with the error, the original position and the attempt number in the headers.
3. `assistant.py` hides personal data, then asks `knowledge.py` for the closest runbooks. RB-01, "Date in the wrong format", comes first.
4. With an AI model, the proposal includes the corrected date. Without one, the reviewer types it.
5. The reviewer confirms. `decisions.py` applies the correction, checks the order again and publishes it to `orders` as attempt 2.
6. The order is booked.

## Design decisions

| Decision | Reason | What it costs |
| --- | --- | --- |
| A person confirms every action | A wrong replay in an ERP is expensive to undo | It is slower than full automation |
| The model can only pick a runbook that search found, with that runbook's action | It cannot invent a procedure | A wrong search result limits the answer |
| Corrections may only touch date, currency, country and quantity | Price, customer and order number are business decisions | Other fixes stay manual |
| Every correction is checked with the same rules as a new order | A fix that would fail again is never sent | The rules must be reusable code |
| The system works without the model | An AI outage must not stop support work | The reviewer types the corrected value |
| Runbooks are Markdown files in Git | The team can review changes like code | The search index is rebuilt at each start |

## When something breaks

| What happens | Result |
| --- | --- |
| The program stops after booking an order but before telling Kafka | The order is delivered again. The ERP sees the same content and ignores it. |
| The program stops after sending a dead letter but before telling Kafka | The same failure can appear as two incidents. Both show the same order, and it is still booked once. |
| Kafka does not confirm a dead letter | The order is not acknowledged, so it is read again |
| Handling a message fails, for example because the disk is full | The consumer goes back to that message. Without this, the next acknowledgement would silently skip it. |
| Two people decide the same incident at the same moment | Only one decision is accepted. The other person sees a message. |
| Kafka is down when a person confirms | The incident opens again |
| The program stops while a decision is being sent | The incident stays in the state "sending" and needs a manual check |
| The same order fails three times | The assistant suggests handing it over and does not suggest another replay |
| The AI model is slow, unavailable or gives a bad answer | The best search result is shown, with a note |

Delivery is "at least once". Orders are booked once because the ERP step ignores an order that it already has.

## Security

- Names, email addresses and phone numbers are hidden before anything reaches the AI model or the page. A message that cannot be parsed is held back completely.
- Text inside a message is treated as data. Even if it misleads the model, the checks and the reviewer still stand between the model and Kafka.
- The review page accepts requests from this computer only and has no sign-in. A shared installation needs company sign-in and a record of who decided.

## Connecting another broker

`app/broker.py` is the only file that knows Kafka. A new broker needs one class with `publish` and `subscribe`, and a subscription with `poll`, `ack`, `rewind` and `close`.

| This project | Kafka | RabbitMQ | IBM MQ |
| --- | --- | --- | --- |
| `ack` | Commit the offset | `basic.ack` | Commit the unit of work |
| `rewind` | Seek to the offset | `basic.nack` with requeue | Back out the unit of work |
| Dead letters | A normal topic | Dead letter exchange | Backout or dead letter queue |

Only Kafka and an in-memory broker are implemented.

## Next steps for production

- Keep incidents in PostgreSQL, so that several copies can run.
- Turn solved incidents into new runbooks after a review.
- Measure how often reviewers accept the suggestion.
