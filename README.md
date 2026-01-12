# quill

Quill is a lightweight high performance message broker inspired by Apache Kafka.

### Notes

1. Proto: large messages could cause message to be unschedulable for long periods of time
   1. posible frame splitting implementation for large messages?
   1. if record doesnt have allocation allowance, push into a high priority scheduling queue
