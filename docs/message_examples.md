# RJDAP sample messages

Generated from `src/protocol.py`. The 22-byte header is split into its fields:

`Version | Type | Task_ID | Worker_ID | Attempt_Num | CRC-32 | Payload_Length | Fragment_ID | Fragment_Index | Fragment_Count`

## 1. WORKER_JOIN (22 bytes)

new worker asks to join

```
header  01 | 01 | 00000000 | 0000 | 0000 | 57dc6628 | 0000 | 0000 | 0000 | 0001
```

## 2. HEARTBEAT (30 bytes)

worker 1 busy on task 25, 4096 hashes done

```
header  01 | 02 | 00000019 | 0001 | 0001 | d0951d0e | 0008 | 0000 | 0000 | 0001
payload 0000001900001000
```

## 3. TASK_DISPATCH (42 bytes)

task 25, range 10000-59999, Assign_Seq 7

```
header  01 | 03 | 00000019 | 0001 | 0001 | 4ea0b841 | 0014 | 0000 | 0000 | 0001
payload 0000000000002710000000000000ea5f00000007
```

## 4. ACK_DISPATCH (22 bytes)

worker 1 accepts task 25

```
header  01 | 04 | 00000019 | 0001 | 0001 | c875fec0 | 0000 | 0000 | 0000 | 0001
```

## 5. TASK_RESULT (64 bytes)

status OK, one entry: number 10001 and its SHA-256 (a K=1 development example; official runs use K=32, which needs 3 fragments)

```
header  01 | 05 | 00000019 | 0001 | 0001 | e83be5f4 | 002a | 0000 | 0000 | 0001
payload 00010000000000002711e443169117a184f91186b401133b20be670c7c0896f9
        886075e5d9b81e9d076b
```

## 6. ACK_RESULT (23 bytes)

Hub accepted the result

```
header  01 | 06 | 00000019 | 0001 | 0001 | ab5491dd | 0001 | 0000 | 0000 | 0001
payload 00
```

## 7. FRAGMENT_NACK (27 bytes)

fragments 1 and 2 of result Fragment_ID 3 are missing

```
header  01 | 07 | 00000019 | 0001 | 0001 | 0c58f03f | 0005 | 0003 | 0000 | 0001
payload 0200010002
```

## 8. JOIN_ACK (22 bytes)

Hub assigns Worker_ID 1

```
header  01 | 08 | 00000000 | 0001 | 0000 | 540f3728 | 0000 | 0000 | 0000 | 0001
```
