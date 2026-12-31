# BridgeLeads Engine

The backend behind **[BridgeLeads](https://bridgeleads.io)**: it reads motivated-seller signals (probate, pre-foreclosure, trustee-sale auctions, tax delinquency, code violations, divorce, death certificates) straight from Washington county recorder, court and treasurer systems. It matches each filing to a parcel and owner where it can, and delivers a list an investor's dialer or CRM can import.

**Status:** live, connected in 20 Washington counties · built solo by [Abenezer Girma](https://linkedin.com/in/abenezer-girma)

## Why it exists
Every county publishes these filings differently, on its own website, so finding them by hand takes investors hours every week. The engine does that reading on a schedule.

## How it works
```
county systems ──► scraper registry ──► normalize & match to parcel/owner ──► enrich (optional contact lookup) ──► deliver
                   (template or                                                                                     CSV / Excel / JSON,
                    county-specific                                                                                 PhoneBurner, webhooks
                    connector)
```
- **Scraper registry:** each county connector resolves either to a county-specific scraper or to one of **8 recorder-platform templates** (Tyler Self-Service, Landmark Web, EagleWeb, AcclaimWeb, Laserfiche WebLink, iDocMarket, AVA/Fidlar, Skagit Recording). New counties on a known platform are added by configuration. Unknown platforms **fail closed** instead of quietly returning bad data.
- **Workers:** Celery + Redis handle scheduled runs, batch exports, delivery, data-quality checks, recovery jobs, and a dialer outbox (PhoneBurner and generic webhook connectors).
- **API:** FastAPI with Stripe billing, plan entitlements, MFA, and account export / deletion flows.
- **Data:** PostgreSQL (SQLAlchemy async + Alembic migrations), with field-level encryption for personal data.

## Engineering practices
- **500+ test files**, run in CI with a secret scan on every push and pull request to `main`
- Security audit before launch: 7 critical and 13 high findings resolved
- Multi-tenant data isolation, PII encryption, and log redaction
- A written build journal and dated handoff docs for every major change (`docs/`)

## Stack
Python · FastAPI · Playwright · Celery · Redis · PostgreSQL · SQLAlchemy · Alembic · Stripe · Docker

## Note
BridgeLeads reads public records and isn't affiliated with any county government. This repository is shared as a code sample; the hosted product is at bridgeleads.io.
