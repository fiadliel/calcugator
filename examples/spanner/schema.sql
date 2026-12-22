CREATE TABLE Clocks (
  DomainId STRING(64) NOT NULL,
  StepMs INT64 NOT NULL,
  Observed INT64 NOT NULL
) PRIMARY KEY (DomainId);

CREATE TABLE Balances (
  DomainId STRING(64) NOT NULL,
  Payer STRING(256) NOT NULL,
  Observed INT64,
  Payload STRING(MAX)
) PRIMARY KEY (DomainId, Payer);

CREATE TABLE Receipts (
  DomainId STRING(64) NOT NULL,
  ReceiptId STRING(64) NOT NULL,
  DueMs INT64 NOT NULL,
  Payload STRING(MAX) NOT NULL
) PRIMARY KEY (DomainId, ReceiptId);

CREATE INDEX DueReceipts ON Receipts (DomainId, DueMs);
