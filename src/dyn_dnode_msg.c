/*
 * Dynomite - A thin, distributed replication layer for multi non-distributed
 * storages. Copyright (C) 2014 Netflix, Inc.
 */

#include <ctype.h>

#include "dyn_dnode_msg.h"

#include "dyn_core.h"
#include "dyn_server.h"
#include "proto/dyn_proto.h"

static uint8_t version = VERSION_10;

static uint64_t dmsg_id;           /* message id counter */
static struct dmsg_tqh free_dmsgq; /* free msg q */

static const struct string MAGIC_STR = string("   $2014$ ");
static const struct string CRLF_STR = string(CRLF);

static rstatus_t dmsg_to_gossip(struct conn *conn, struct ring_msg *rmsg);

static bool dyn_parse_core(struct msg *r) {
  struct dmsg *dmsg;
  struct mbuf *b;
  uint8_t *p = r->pos, *token;
  uint8_t ch = ' ';
  uint64_t num = 0;

  dyn_parse_state_t dyn_state = r->dyn_parse_state;
  log_debug(LOG_VVERB, "dyn_parse_state:  %d", r->dyn_parse_state);

  if (r->dyn_parse_state == DYN_DONE)
    return true;

  b = STAILQ_LAST(&r->mhdr, mbuf, next);

  dmsg = r->dmsg;
  if (dmsg == NULL) {
    r->dmsg = dmsg_get();
    dmsg = r->dmsg;
    if (dmsg == NULL) {  // should track this as a dropped message
      loga("unable to create a new dmsg");
      goto error;  // should count as OOM error
    }
    dmsg->owner = r;
  }

  token = NULL;

  for (p = r->pos; p < b->last; p++) {
    ch = *p;
    switch (dyn_state) {
      case DYN_START:
        log_debug(LOG_VVERB, "DYN_START");
        if (ch != ' ' && ch != '$') {
          break;
        }

        if (ch == ' ') {
          if (token == NULL) token = p;

          break;
        }

        if (ch == '$') {
          if (p + 5 < b->last) {
            if ((*(p + 1) == '2') && (*(p + 2) == '0') && (*(p + 3) == '1') &&
                (*(p + 4) == '4') && (*(p + 5) == '$')) {
              dyn_state = DYN_MAGIC_STRING;
              p += 5;
            } else {
              // goto skip;
              token = NULL;  // reset
            }
          } else {
            goto split;
          }
        } else {
          loga("Facing a weird char %c", ch);
          // goto skip;
          token = NULL;  // reset
        }

        break;

      case DYN_MAGIC_STRING:
        log_debug(LOG_VVERB, "DYN_MAGIC_STRING");
        if (ch == ' ') {
          dyn_state = DYN_MSG_ID;
          num = 0;
          break;
        } else {
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          token = NULL;
          loga("Facing a weird char %c", ch);
          // goto skip;
          dyn_state = DYN_START;
        }

        break;

      case DYN_MSG_ID:
        log_debug(LOG_VVERB, "DYN_MSG_ID num = %" PRIu64, num);
        if (isdigit(ch)) {
          num = num * 10 + (uint64_t)(ch - '0');
        } else if (ch == ' ' && isdigit(*(p - 1))) {
          log_debug(LOG_VERB, "MSG ID : %" PRIu64, num);
          dmsg->id = num;
          dyn_state = DYN_TYPE_ID;
          num = 0;
        } else {
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          // goto skip;
          token = NULL;  // reset
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }
        break;

      case DYN_TYPE_ID:
        log_debug(LOG_VVERB, "DYN_TYPE_ID: num = %" PRIu64, num);
        if (isdigit(ch)) {
          num = num * 10 + (uint64_t)(ch - '0');
        } else if (ch == ' ' && isdigit(*(p - 1))) {
          log_debug(LOG_VERB, "Type Id: %" PRIu64, num);
          // A number past the last type would wrap into a valid one: make
          // it a type no parser accepts.
          dmsg->type =
              num <= GOSSIP_SHUTDOWN ? (dmsg_type_t)num : DMSG_PARSE_ERROR;
          dyn_state = DYN_BIT_FIELD;
          num = 0;
        } else {
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          token = NULL;
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }

        break;

      case DYN_BIT_FIELD:
        log_debug(LOG_VVERB, "DYN_FLAGS_FIELD, num = %" PRIu64, num);
        if (isdigit(ch)) {
          num = num * 10 + (uint64_t)(ch - '0');
        } else if (ch == ' ' && isdigit(*(p - 1))) {
          log_debug(LOG_VERB, "DYN_FLAGS_FIELD: %" PRIu64, num);
          dmsg->flags = num & 0xF;
          dyn_state = DYN_VERSION;
          num = 0;
        } else {
          token = NULL;
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }

        break;

      case DYN_VERSION:
        log_debug(LOG_VVERB, "DYN_VERSION: num = %" PRIu64, num);
        if (isdigit(ch)) {
          num = num * 10 + (uint64_t)(ch - '0');
        } else if (ch == ' ' && isdigit(*(p - 1))) {
          log_debug(LOG_VERB, "VERSION : %" PRIu64, num);
          // Only logged: keep it in range.
          dmsg->version = (dmsg_version_t)MIN(num, UINT32_MAX);
          dyn_state = DYN_SAME_DC;
          num = 0;
        } else {
          token = NULL;
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }

        break;

      case DYN_SAME_DC:
        if (isdigit(ch)) {
          dmsg->same_dc = (uint8_t)(ch - '0');
          log_debug(LOG_VERB, "DYN_SAME_DC %d", dmsg->same_dc);
        } else if (ch == ' ' && isdigit(*(p - 1))) {
          dyn_state = DYN_DATA_LEN;
          num = 0;
        } else {
          token = NULL;
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }

        break;

      case DYN_DATA_LEN:
        log_debug(LOG_VVERB, "DYN_DATA_LEN: num = %" PRIu64, num);
        if (ch == '*') {
          break;
        } else if (isdigit(ch)) {
          num = num * 10 + (uint64_t)(ch - '0');
        } else if (ch == ' ' && isdigit(*(p - 1))) {
          log_debug(LOG_VERB, "Data len: %" PRIu64, num);
          dmsg->mlen = (uint32_t)num;
          dyn_state = DYN_DATA;
          num = 0;
        } else {
          token = NULL;
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }
        break;

      case DYN_DATA:
        log_debug(LOG_VVERB, "DYN_DATA");
        if (p + dmsg->mlen < b->last) {
          dmsg->data = p;
          p += dmsg->mlen - 1;
          dyn_state = DYN_SPACES_BEFORE_PAYLOAD_LEN;
        } else {
          // loga("char is '%c %c %c %c'", *(p-2), *(p-1), ch, *(p+1));
          goto split;
        }

        break;

      case DYN_SPACES_BEFORE_PAYLOAD_LEN:
        log_debug(LOG_VVERB, "DYN_SPACES_BEFORE_PAYLOAD_LEN");
        if (ch == ' ') {
          break;
        } else if (ch == '*') {
          dyn_state = DYN_PAYLOAD_LEN;
          num = 0;
        }

        break;

      case DYN_PAYLOAD_LEN:

        if (isdigit(ch)) {
          num = num * 10 + (uint64_t)(ch - '0');
        } else if (ch == CR) {
          log_debug(LOG_VERB, "Payload len: %" PRIu64, num);
          dmsg->plen = (uint32_t)num;
          num = 0;
          dyn_state = DYN_CRLF_BEFORE_DONE;
        } else {
          token = NULL;
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }
        break;

      case DYN_CRLF_BEFORE_DONE:
        log_debug(LOG_VVERB, "DYN_CRLF_BEFORE_DONE");
        if (*p == LF) {
          dyn_state = DYN_DONE;
        } else {
          token = NULL;
          dyn_state = DYN_START;
          if (ch == '$') p -= 1;
        }

        break;

      case DYN_DONE:
        log_debug(LOG_VVERB, "DYN_DONE");
        r->mlen -= (uint32_t)(p - r->pos);
        r->pos = p;
        dmsg->payload = p;
        r->dyn_parse_state = DYN_DONE;
        b->pos = p;
        goto done;
        break;

      default:
        NOT_REACHED();
        break;
    }
  }

  log_debug(LOG_DEBUG, "Not fully parsed yet!!!!!!");
split:
  // this is an attempt at recovery when we got a bad message
  // we try to look for the start of the next good one and throw away the bad
  // part
  if (r->dyn_parse_state == DYN_START) {
    r->result = MSG_PARSE_AGAIN;
    if (b->last == b->end) {
      struct mbuf *nbuf = mbuf_get();
      if (nbuf == NULL) {
        loga("Unable to obtain a new mbuf for replacement!");
        mbuf_put(b);
        nbuf = mbuf_get();
        mbuf_insert_head(&r->mhdr, nbuf);
        r->pos = nbuf->pos;
        return false;
      }

      // replacing the bad mbuf with a new and empty mbuf
      mbuf_insert(&r->mhdr, nbuf);
      mbuf_remove(&r->mhdr, b);
      mbuf_put(b);
      r->pos = nbuf->pos;
      return false;
    } else {  // split it and throw away the bad portion
      struct mbuf *nbuf;

      nbuf = mbuf_split(&r->mhdr, r->pos, NULL, NULL);
      if (nbuf == NULL) {
        return DN_ENOMEM;
      }
      mbuf_insert(&r->mhdr, nbuf);
      mbuf_remove(&r->mhdr, b);
      mbuf_put(b);
      r->pos = nbuf->pos;
      return false;
    }
  }

  if (mbuf_length(b) == 0 || b->last == b->end) {
    log_debug(LOG_DEBUG, "Would this case ever happen?");
    r->result = MSG_PARSE_AGAIN;
    return false;
  }

  if (r->pos == b->last) {
    log_debug(LOG_DEBUG, "Forward to reading the new block of data");
    r->dyn_parse_state = DYN_START;
    r->result = MSG_PARSE_AGAIN;
    token = NULL;
    return false;
  }

  if (log_loggable(LOG_VVERB)) {
    log_debug(LOG_VVERB, "in split");
  }
  r->dyn_parse_state = DYN_START;
  r->pos = token;
  r->result = MSG_PARSE_REPAIR;
  if (log_loggable(LOG_VVERB)) {
    log_hexdump(LOG_VVERB, b->pos, mbuf_length(b),
                "split and inspecting req %" PRIu64
                " "
                "res %d type %d state %d",
                r->id, r->result, r->type, r->dyn_parse_state);

    log_hexdump(LOG_VVERB, b->start, b->last - b->start,
                "split and inspecting full req %" PRIu64
                " "
                "res %d type %d state %d",
                r->id, r->result, r->type, r->dyn_parse_state);
  }
  return false;

done:
  r->pos = p;
  dmsg->source_address = r->owner->addr;
  log_debug(LOG_DEBUG,
            "MSG ID: %" PRIu64
            ", type: %d, secured %d, version %d, same_dc %d, datalen %u, "
            "payload len: %u",
            dmsg->id, dmsg->type, dmsg->flags & 0x1, dmsg->version,
            dmsg->same_dc, dmsg->mlen, dmsg->plen);

  if (log_loggable(LOG_VVERB)) {
    log_debug(LOG_VVERB, "at done with p at %p", p);
    log_hexdump(LOG_VVERB, r->pos, b->last - r->pos,
                "done and inspecting req %" PRIu64
                " "
                "res %d type %d state %d",
                r->id, r->result, r->type, r->dyn_parse_state);
    log_hexdump(LOG_VVERB, b->start, b->last - b->start,
                "inspecting req %" PRIu64
                " "
                "res %d type %d state %d",
                r->id, r->result, r->type, r->dyn_parse_state);
  }

  return true;

error:
  log_debug(LOG_ERR, "at error for state %d and c %c", dyn_state, *p);
  r->result = MSG_PARSE_ERROR;
  r->pos = p;
  errno = EINVAL;

  if (log_loggable(LOG_ERR)) {
    log_hexdump(LOG_ERR, b->pos, mbuf_length(b),
                "parsed bad req %" PRIu64
                " "
                "res %d type %d state %d",
                r->id, r->result, r->type, dyn_state);
    log_hexdump(LOG_ERR, p, b->last - p,
                "inspecting req %" PRIu64
                " "
                "res %d type %d state %d",
                r->id, r->result, r->type, dyn_state);
  }
  r->dyn_parse_state = dyn_state;

  return false;
}

/*
 * The built-in peer encryption was removed. A message with the encryption
 * bit comes from a node that still has it on; its payload can't be read, so
 * fail the parse, which closes the connection.
 */
static bool dmsg_encrypted(struct msg *r) {
  if (!(r->dmsg->flags & 0x1)) {
    return false;
  }

  log_warn("%s sent an encrypted message, closing it: peer encryption is no "
           "longer supported, set secure_server_option to none on every node",
           print_obj(r->owner));
  r->result = MSG_PARSE_ERROR;
  errno = EPROTO;
  return true;
}

static void data_store_parse_req(struct msg *r, struct context *ctx) {
  if (g_data_store == DATA_REDIS) {
    return redis_parse_req(r, ctx);
  } else if (g_data_store == DATA_MEMCACHE) {
    return memcache_parse_req(r, ctx);
  } else {
    ASSERT_LOG(false, "invalid datastore");
    exit(1);
  }
}

void dyn_parse_req(struct msg *r, struct context *ctx) {
  struct mbuf *b = STAILQ_LAST(&r->mhdr, mbuf, next);

  if (dyn_parse_core(r)) {
    struct dmsg *dmsg = r->dmsg;
    struct conn *conn = r->owner;
    conn->same_dc = !!dmsg->same_dc;

    if (dmsg_encrypted(r)) return;

    if (dmsg->type != DMSG_UNKNOWN && dmsg->type != DMSG_REQ &&
        dmsg->type != DMSG_REQ_FORWARD && dmsg->type != GOSSIP_SYN) {
      r->state = 0;
      r->result = MSG_PARSE_OK;
      r->dyn_parse_state = DYN_DONE;
      return;
    }

    if (dmsg->type == GOSSIP_SYN) {
      /*
       * The payload is taken from one mbuf, the one its header ends in
       * (TODO: payloads of more than one mbuf). The length is the sender's
       * word: don't go by it past the data that has arrived.
       */
      if (dmsg->plen > (size_t)(b->end - b->pos)) {
        log_warn("%s sent gossip of %" PRIu32
                 " bytes, more than fits in an "
                 "mbuf, closing it",
                 print_obj(conn), dmsg->plen);
        r->result = MSG_PARSE_ERROR;
        errno = EINVAL;
        return;
      }
      if (dmsg->plen > (size_t)(b->last - b->pos)) {
        /* the rest is still to come, into this mbuf */
        r->result = MSG_PARSE_AGAIN;
        return;
      }
      dmsg->payload = b->pos;

      b->pos = b->pos + dmsg->plen;
      r->pos = b->pos;
      r->result = MSG_PARSE_OK;
      return;
    }

    return data_store_parse_req(r, ctx);
  }

  // bad case
  if (log_loggable(LOG_VVERB)) {
    log_debug(LOG_VVERB, "Bad or split message");  // fix me to do something
    msg_dump(LOG_VVERB, r);
  }
  r->result = MSG_PARSE_AGAIN;
}

static void data_store_parse_rsp(struct msg *r, struct context *ctx) {
  if (g_data_store == DATA_REDIS) {
    return redis_parse_rsp(r, ctx);
  } else if (g_data_store == DATA_MEMCACHE) {
    return memcache_parse_rsp(r, ctx);
  } else {
    ASSERT_LOG(false, "invalid datastore");
    exit(1);
  }
}

void dyn_parse_rsp(struct msg *r, struct context *ctx) {
  if (log_loggable(LOG_VVERB)) {
    log_debug(LOG_VVERB,
              ":::::::::::::::::::::: In dyn_parse_rsp, start to process "
              "response :::::::::::::::::::::::: ");
    msg_dump(LOG_VVERB, r);
  }

  if (dyn_parse_core(r)) {
    struct dmsg *dmsg = r->dmsg;
    struct conn *conn = r->owner;
    conn->same_dc = !!dmsg->same_dc;

    if (dmsg_encrypted(r)) return;

    if (dmsg->type != DMSG_UNKNOWN && dmsg->type != DMSG_RES) {
      log_debug(LOG_DEBUG, "Resp parser: I got a dnode msg of type %d",
                dmsg->type);
      r->state = 0;
      r->result = MSG_PARSE_OK;
      r->dyn_parse_state = DYN_DONE;
      return;
    }

    return data_store_parse_rsp(r, ctx);
  }

  // bad case
  if (log_loggable(LOG_DEBUG)) {
    log_debug(LOG_DEBUG,
              "Resp: bad message - cannot parse");  // fix me to do something
    msg_dump(LOG_DEBUG, r);
  }

  r->result = MSG_PARSE_AGAIN;
}

void dmsg_free(struct dmsg *dmsg) {
  log_debug(LOG_VVVERB, "free dmsg %p id %" PRIu64 "", dmsg, dmsg->id);
  dn_free(dmsg);
}

void dmsg_put(struct dmsg *dmsg) {
  if (log_loggable(LOG_VVVERB)) {
    log_debug(LOG_VVVERB, "put dmsg %p id %" PRIu64 "", dmsg, dmsg->id);
  }
  TAILQ_INSERT_HEAD(&free_dmsgq, dmsg, m_tqe);
}

void dmsg_dump(struct dmsg *dmsg) {
  log_debug(LOG_VVVERB,
            "dmsg dump: id %" PRIu64
            " version %d  flags %d type %d len %" PRIu32 "  plen %" PRIu32 " ",
            dmsg->id, dmsg->version, dmsg->flags, dmsg->type, dmsg->mlen,
            dmsg->plen);
}

void dmsg_init(void) {
  log_debug(LOG_VVVERB, "dmsg size %zu", sizeof(struct dmsg));

  dmsg_id = 0;
  TAILQ_INIT(&free_dmsgq);
}

void dmsg_deinit(void) {
  struct dmsg *dmsg, *ndmsg;

  for (dmsg = TAILQ_FIRST(&free_dmsgq); dmsg != NULL; dmsg = ndmsg) {
    ASSERT(TAILQ_COUNT(&free_dmsgq) > 0);
    ndmsg = TAILQ_NEXT(dmsg, m_tqe);
    dmsg_free(dmsg);
  }
  ASSERT(TAILQ_COUNT(&free_dmsgq) == 0);
}

bool dmsg_empty(struct dmsg *dmsg) { return dmsg->mlen == 0 ? true : false; }

struct dmsg *dmsg_get(void) {
  struct dmsg *dmsg;

  if (!TAILQ_EMPTY(&free_dmsgq)) {
    ASSERT(TAILQ_COUNT(&free_dmsgq) > 0);

    dmsg = TAILQ_FIRST(&free_dmsgq);
    TAILQ_REMOVE(&free_dmsgq, dmsg, m_tqe);
    goto done;
  }

  dmsg = dn_alloc(sizeof(*dmsg));
  if (dmsg == NULL) {
    return NULL;
  }

done:
  // STAILQ_INIT(&dmsg->mhdr);
  dmsg->mlen = 0;
  dmsg->data = NULL;

  dmsg->plen = 0;
  dmsg->payload = NULL;

  dmsg->type = DMSG_UNKNOWN;
  dmsg->version = VERSION_10;
  dmsg->id = 0;
  dmsg->source_address = NULL;
  dmsg->owner = NULL;
  dmsg->flags = 0;
  dmsg->same_dc = 1;

  return dmsg;
}

rstatus_t dmsg_write(struct mbuf *mbuf, uint64_t msg_id, uint8_t type,
                     struct conn *conn, uint32_t payload_len) {
  mbuf_write_string(mbuf, &MAGIC_STR);
  mbuf_write_uint64(mbuf, msg_id);

  // type
  mbuf_write_char(mbuf, ' ');
  mbuf_write_uint8(mbuf, type);

  // bit field
  mbuf_write_char(mbuf, ' ');
  // flags: the encryption bit is never set
  mbuf_write_uint8(mbuf, 0);

  // version
  mbuf_write_char(mbuf, ' ');
  mbuf_write_uint8(mbuf, version);

  // same-dc
  mbuf_write_char(mbuf, ' ');
  if (conn->same_dc)
    mbuf_write_uint8(mbuf, 1);
  else
    mbuf_write_uint8(mbuf, 0);

  // data
  mbuf_write_char(mbuf, ' ');
  mbuf_write_char(mbuf, '*');

  // data: unused since the encryption key went away
  mbuf_write_uint32(mbuf, 1);
  mbuf_write_char(mbuf, ' ');
  mbuf_write_char(mbuf, 'd');

  mbuf_write_char(mbuf, ' ');
  mbuf_write_char(mbuf, '*');
  mbuf_write_uint32(mbuf, payload_len);
  mbuf_write_string(mbuf, &CRLF_STR);

  return DN_OK;
}

// Used in gossip forwarding msg only for now
rstatus_t dmsg_write_mbuf(struct mbuf *mbuf, uint64_t msg_id, uint8_t type,
                          struct conn *conn, uint32_t plen) {
  mbuf_write_string(mbuf, &MAGIC_STR);
  mbuf_write_uint64(mbuf, msg_id);
  mbuf_write_char(mbuf, ' ');
  mbuf_write_uint8(mbuf, type);
  mbuf_write_char(mbuf, ' ');

  // flags: the encryption bit is never set
  mbuf_write_uint8(mbuf, 0);

  mbuf_write_char(mbuf, ' ');
  mbuf_write_uint8(mbuf, version);

  // same-dc
  mbuf_write_char(mbuf, ' ');
  if (conn->same_dc)
    mbuf_write_uint8(mbuf, 1);
  else
    mbuf_write_uint8(mbuf, 0);

  // mbuf_write_string(mbuf, &CRLF_STR);
  mbuf_write_char(mbuf, ' ');
  mbuf_write_char(mbuf, '*');

  // data: unused since the encryption key went away
  mbuf_write_uint32(mbuf, 1);
  mbuf_write_char(mbuf, ' ');
  mbuf_write_char(mbuf, 'a');

  // mbuf_write_string(mbuf, &CRLF_STR);
  mbuf_write_char(mbuf, ' ');
  mbuf_write_char(mbuf, '*');
  mbuf_write_uint32(mbuf, plen);

  mbuf_write_string(mbuf, &CRLF_STR);

  return DN_OK;
}

/*
 * Hand a peer's gossip to the gossip thread, which takes what has queued up
 * once every gossip interval. Gossip that finds the queue full is dropped: a
 * node gossips once per interval, so only a flood gets that far.
 */
static rstatus_t dmsg_to_gossip(struct conn *conn, struct ring_msg *rmsg) {
  static struct log_ratelimit rl;
  uint64_t suppressed;

  if (CBUF_IsFull(C2G_InQ)) {
    if (log_ratelimit(&rl, &suppressed)) {
      log_warn(
          "%s sent gossip with %d waiting for the gossip thread, "
          "dropped it (%" PRIu64 " more since the last such line)",
          print_obj(conn), C2G_InQ_SIZE, suppressed);
    }
    ring_msg_deinit(rmsg);
    return DN_ERROR;
  }
  CBUF_Push(C2G_InQ, rmsg);

  return DN_OK;
}

/*
 * The last c in [start, end), or NULL if there is none.
 */
static uint8_t *dmsg_rfind(uint8_t *start, uint8_t *end, uint8_t c) {
  while (end > start) {
    if (*--end == c) {
      return end;
    }
  }

  return NULL;
}

/*
 * Read all of [p, end) as a decimal number of at most max.
 */
static bool dmsg_parse_num(const uint8_t *p, const uint8_t *end, uint64_t max,
                           uint64_t *num) {
  uint64_t n = 0;

  if (p == end) {
    return false;
  }
  for (; p < end; p++) {
    uint64_t digit;

    if (!isdigit(*p)) {
      return false;
    }
    digit = (uint64_t)(*p - '0');
    if (digit > max || n > (max - digit) / 10) {
      return false;
    }
    n = n * 10 + digit;
  }
  *num = n;

  return true;
}

/*
 * Parse one node of a gossip message, [start, end), into rnode:
 *
 *   dc$rack$token,timestamp,state,address
 *
 * with one token (no vnodes). The fields are found from the right, so only
 * the datacenter's name could hold a separator. Every one must be there, and
 * the token, timestamp and state must be numbers in range: this comes from
 * the network, from whoever can reach the peer port.
 */
static bool dmsg_parse_node(uint8_t *start, uint8_t *end,
                            struct gossip_node *rnode) {
  uint8_t *addr, *state, *ts, *token, *rack; /* the separator before each */
  uint64_t num;

  if ((addr = dmsg_rfind(start, end, ',')) == NULL ||
      (state = dmsg_rfind(start, addr, ',')) == NULL ||
      (ts = dmsg_rfind(start, state, ',')) == NULL ||
      (token = dmsg_rfind(start, ts, '$')) == NULL ||
      (rack = dmsg_rfind(start, token, '$')) == NULL) {
    return false;
  }
  if (rack == start || token == rack + 1 || end == addr + 1) {
    /* no datacenter, rack or address */
    return false;
  }

  if (parse_dyn_token(token + 1, (uint32_t)(ts - token - 1), &rnode->token) !=
      DN_OK) {
    return false;
  }
  if (!dmsg_parse_num(ts + 1, state, UINT64_MAX, &rnode->ts)) {
    return false;
  }
  if (!dmsg_parse_num(state + 1, addr, UNKNOWN, &num)) {
    return false;
  }
  rnode->state = (uint8_t)num;

  return string_copy(&rnode->dc, start, (uint32_t)(rack - start)) == DN_OK &&
         string_copy(&rnode->rack, rack + 1, (uint32_t)(token - rack - 1)) ==
             DN_OK &&
         string_copy(&rnode->name, addr + 1, (uint32_t)(end - addr - 1)) ==
             DN_OK &&
         string_copy(&rnode->pname, addr + 1, (uint32_t)(end - addr - 1)) ==
             DN_OK; /* need to add port */
}

/*
 * Parse the payload of a GOSSIP_SYN, the sender's view of the ring, and
 * hand it to the gossip thread:
 *
 *   node1|node2|...
 *
 * each as dmsg_parse_node() reads it; the last one comes first in the ring
 * message. A payload that isn't all of that is dropped whole.
 */
static struct ring_msg *dmsg_parse(struct conn *conn, struct dmsg *dmsg) {
  static struct log_ratelimit rl;
  struct server_pool *sp = (struct server_pool *)dmsg->owner->owner->owner;
  uint8_t *start = dmsg->payload;
  uint8_t *end = start + dmsg->plen;
  uint32_t count = 1;
  uint64_t suppressed;

  for (uint8_t *p = start; p < end; p++) {
    if (*p == '|') {
      count++;
    }
  }

  struct ring_msg *ring_msg = create_ring_msg_with_size(count, true);
  if (ring_msg == NULL) {
    log_debug(LOG_ERR, "Error: unable to create a new ring msg!");
    // we just drop this msg
    return NULL;
  }

  ring_msg->sp = sp;
  ring_msg->cb = gossip_msg_peer_update;

  for (uint32_t i = 0; i < count; i++) {
    struct gossip_node *rnode = array_get(&ring_msg->nodes, i);
    uint8_t *bar = dmsg_rfind(start, end, '|');

    if (!dmsg_parse_node(bar == NULL ? start : bar + 1, end, rnode)) {
      if (log_ratelimit(&rl, &suppressed)) {
        log_warn("%s sent gossip that can't be parsed, dropped it (%" PRIu64
                 " more since the last such line)",
                 print_obj(conn), suppressed);
      }
      ring_msg_deinit(ring_msg);
      return NULL;
    }
    rnode->port = sp->dnode_proxy_endpoint.port;
    rnode->is_local = false;

    end = bar;
  }

  // TODOs: should move this outside
  if (dmsg_to_gossip(conn, ring_msg) != DN_OK) {
    return NULL;
  }

  return ring_msg;
}

/*
 * return : true to bypass all processing from the stack
 *          false to go through the whole stack to process a given msg
 */
bool dmsg_process(struct context *ctx, struct conn *conn, struct dmsg *dmsg) {
  ASSERT(dmsg != NULL);
  ASSERT(conn->dyn_mode);

  switch (dmsg->type) {
    case GOSSIP_SYN:
      log_debug(LOG_DEBUG, "I have got a GOSSIP_SYN!!!!!!");
      dmsg_dump(dmsg);
      // TODOs: fix this to reply the 1st time sender
      // dnode_rsp_gos_syn(ctx, conn, dmsg->owner);
      dmsg_parse(conn, dmsg);
      return true;

    case CRYPTO_HANDSHAKE:
      log_debug(LOG_DEBUG,
                "I have a crypto handshake msg and processing it now");
      // TODOs: will work on this to optimize the performance
      return true;

    case GOSSIP_SYN_REPLY:
      log_debug(LOG_DEBUG, "I have got a GOSSIP_SYN_REPLY!!!!!!");

      return true;
    default:
      log_debug(LOG_DEBUG, "nothing to do");
  }

  return false;
}
