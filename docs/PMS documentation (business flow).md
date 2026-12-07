
# PMS Audit-Bridge — Business Process Guide

*7 December 2026 · Amit*

## 1. Introduction

This system keeps an exact record of every share and every rupee of cash that each client owns in a Portfolio Management Service (PMS). It takes in the trades, checks them against the custodian (the bank that actually holds the shares), adjusts holdings for company events such as splits, bonuses and dividends, and produces reports.

**Who uses it:** the operations and back-office team of the PMS. They upload files every day, review differences, approve company events and download reports for clients and auditors.

**Why it exists:** the PMS keeps its own books (called the FA, or Fund Accounting, side). The custodian keeps a second, independent set of books. Both must always agree. This system builds the PMS books and shows every place where they do not agree with the custodian, so that nothing is missed.

**Key words used in this guide** (a full glossary is at the end):

- **Client / Actual Code** – one real investor.
- **Scheme / Virtual Code** – one investor can have many sub-accounts (one per investment strategy). Every trade is booked against a virtual code.
- **ISIN** – the unique 12-character code of a share or fund, for example INE002A01018.
- **Holding** – how many shares of an ISIN a client owns on a given date.
- **Corporate action** – an event announced by a company that changes holdings or pays money: split, bonus, dividend, merger, demerger.
- **Record date** – the date the company uses to decide who is eligible for a corporate action.

## 2. How the business flows, start to end

Every working day follows the same cycle: **load the trades, check them against the custodian, commit them, let holdings and cash update, then handle any company events and report.** Nothing reaches the final books until the day’s trades have been compared with the custodian. Mutual fund trades and OPI/OPO entries are the two exceptions: each comes in a file of its own and is committed without a custodian check (3.7, 3.8).

1. **Prices and masters are kept up to date.** The daily closing price file (Bhav Copy) is uploaded, and client and security lists grow automatically as new codes appear in trade files.
2. The operator picks an upload date and uploads two kinds of files for each trade date: the custodian’s files (what the bank says happened) and the PMS transaction file (what our books say happened). A corrected file can be uploaded later. It replaces or adds to the date’s trades (3.6).
3. Mutual fund trades come in their own file, on the Mutual Funds tab. The operator checks its field mapping and commits it. There is no custodian file and no matching (3.7).
4. Shares or mutual fund units moved in or out from another system (OPI and OPO) come in their own file, on the OPI/OPO tab. One upload takes both kinds; the system tells them apart by the file’s columns. The operator checks its field mapping and commits it. There is no custodian file and no matching (3.8).
5. **Each file is checked** for the right layout, the right date and the right values before it is accepted.
6. **The two sides are matched.** Every trade is compared at the real-client level. Differences are listed as exceptions.
7. **The operator reviews the exceptions** and downloads the difference report if needed.
8. The operator commits the day. The trades are saved into the permanent transaction book. After a corrected file, the date can be committed again, so our books for that date always equal its latest files.
9. **Holdings and cash are updated automatically** in the background for every client touched by that day’s trades.
10. **Company events are processed** when announced: split, bonus, dividend, merger, demerger. Each one is previewed, checked against the custodian, and then applied. Holdings are rebuilt for the affected clients.
11. **Holdings are compared with the custodian’s holding statement** as a second, end-of-period check.
12. **Reports are produced**: holdings, transactions, cash and corporate action reports, for one client, all clients, or one share.

![The daily cycle](media/image1.png)

*Daily cycle and company events · how they feed holdings, checks and reports*

The top row runs every day. Corporate actions run when a company announces one. Both feed the same holdings and cash, which the Holding Comparison and the reports read.

## 3. The modules, one by one

The modules are described below in the order the work happens: master data first, then the daily trade cycle, then company events, then checks and reports.

### 3.1 Client Master

The Client Master is the list of every client account. Each row links one **virtual code** (a scheme or sub-account) to its **actual code** (the real investor).

- One actual code can have many virtual codes, sometimes dozens. Each virtual code belongs to exactly one actual code.
- Trades, holdings and cash are always kept at the virtual code level.
- The custodian only knows actual codes. So whenever our data is compared with the custodian, all virtual codes of a client are first added together under the actual code.
- New codes are added automatically when they first appear in a committed trade file.
- Every column heading has a filter icon. It opens a list of the values in that column, with a search box and tick boxes. The operator can tick several values, and can search again to tick more. The table changes only when the operator clicks **Apply**. Closing the list without it drops the new ticks. Typing a search and clicking **Apply** without changing any tick shows every match. For example, searching HCAY shows every client whose code contains HCAY. **(Blank)** finds clients with no value.
- A client is shown when it matches every filtered column. Within one column, any ticked value is enough. For example, ticking one actual code shows every virtual code under it.
- The active filters are listed above the table. **×** removes one filter and **Clear all** removes them all.
- **Sort by** puts the list in order. The operator chooses a column, then **A→Z** or **Z→A**. Clicking the same button again brings back the normal order. Blank values always come last.
- **Export** downloads the filtered list in the order shown, with the columns on screen.
- By default the screen shows virtual code, actual code, client name, status, group name, scheme code, client status, DP client ID (the client’s demat account number) and inception date.
- **View Columns** opens a panel to choose the columns. The operator removes a column with **×** and adds any other Client Master column by clicking it under **Add a column**, where a search box finds a column by name. **Reset to default** brings back the default columns. **Close** at the top right hides the panel.
- Virtual code and actual code are always shown and cannot be removed. They are what identify each row.
- Every client detail can be shown, including PAN, Aadhaar, bank accounts and nominees. Only the system’s own record-keeping fields (who created a row and when) are never offered.
- The chosen columns are remembered in the operator’s own browser. Another computer or another browser starts with the default columns.
- **Export** downloads a CSV file (a plain spreadsheet file that Excel opens) of every client that matches the search, with the columns on screen.

### 3.2 Security Master

The Security Master is the list of every share and fund the PMS has dealt in: ISIN, security code, security name, asset class and fund sector.

- New ISINs are added automatically from committed trade files.
- When a merger or demerger creates a new company, its ISIN is added here at that time.
- Every corporate action screen picks its share from this list.
- Asset Class and Fund Sector show a dash (–) until the operator fills them in. New securities always start empty.
- To fill them in, the operator uses **Update Asset Class and Fund Sector** under the table: search by security name, ISIN or security code, pick the security, type the values and click **Update**. The table shows the new values straight away.
- Values already used for other securities are offered while typing. This helps keep the spelling the same.
- A saved value can be changed later. Emptying a field and clicking **Update** removes the value. Each value can be up to 100 characters.
- **Bulk Update** fills many securities from one CSV file. **Download Template** gives the list with the values already saved. The operator fills in Asset Class and Fund Sector and uploads the file.
- The screen first shows what will change, what stays the same and which rows are skipped. Nothing is saved until the operator clicks **Apply**.
- Rows are matched by ISIN only. The security name and code in the file are never saved, and a file never adds a new security.
- A blank cell keeps the saved value, so a half-filled file cannot erase data. To remove a value, the operator updates that one security.
- A row is skipped if its ISIN is missing, is not in the Security Master, or is in the file twice with different values. It is also skipped if a value is longer than 100 characters. CASH is updated one at a time only, because it has no ISIN.
- Every skipped row is listed with its row number, its data from the file and every reason it was skipped. The list stays on the screen after the operator clicks **Apply**, so the rows can be corrected and uploaded again.
- The operator can remove the chosen file with the **×** beside its name. This only clears the screen. It does not undo values that are already saved.
- The screen warns when a value is spelled with different capital letters, for example Equity and equity. The file can still be applied.
- Asset Class and Fund Sector are shown only on this screen. Reports and Analytics do not use them.

### 3.3 Transaction Type Master

The Transaction Type Master is the list of transaction type codes and what each one means. For example, BY- means a buy and SL+ means a sell.

- It started with 28 types: buys and sells, fund deposits and withdrawals, dividends, interest, fees, charges and security in or out.
- Each code appears only once. This keeps the meaning of every code clear.
- The screen has one search box. Typing a code or part of a description shows the matching types.
- To add a new type, the operator clicks **+ Add**, fills in **Transaction Type** and **Transaction Description**, and clicks **Add**. Both fields are required.
- The new type is saved, the window closes and a message confirms it. The code is saved in capital letters.
- If the code already exists, the type is not added and the window shows a message.
- Existing types cannot be changed or deleted on the screen yet.

### 3.4 Scheme Master

The Scheme Master is the list of PMS schemes (investment strategies), for example PriceBridge - Upswing and PriceBridge - Honeycomb.

- Each scheme shows its acronym, UCC / strategy code, DP ID (its depository account number), type, status, pool bank account and dividend bank account.
- Each scheme name, UCC / strategy code and acronym appears only once. This keeps every scheme clearly identified.
- The screen has one search box. Typing a scheme name, acronym or UCC shows the matching schemes.
- The list was first loaded from the schemes master file.
- To add a new scheme, the operator clicks **+ Add**, fills in the form and clicks **Add**. The window closes and a message confirms the new scheme.
- Scheme Name, UCC / Strategy, Scheme Acronym, Scheme Type and Scheme Active are required. The bank details are optional, because some schemes (for example Direct MF and NDPMS) have none.
- Bank details must be complete: a pool bank account needs its IFSC, and a dividend bank account needs its bank name. This stops half-filled bank details being saved.
- Scheme Status is not asked for. It is set from Scheme Active: Yes gives Active, No gives Inactive.
- If the name, UCC or acronym already exists, the scheme is not added and the window shows which one.
- Existing schemes cannot be changed or deleted on the screen yet.
- It is not linked to client accounts yet. Client records write the scheme name slightly differently, for example “PriceBridge Upswing” instead of “PriceBridge - Upswing”.

### 3.5 Bhav Copy (daily closing prices)

The Bhav Copy is the exchange’s daily file of closing prices. The operator uploads it on the Bhav Copy page.

- It is used only for valuation: **market value = quantity held × latest closing price**.
- It does not change any holding or cash balance.
- If a price is missing for a share, its market value shows as zero, so a zero value should be checked against the price file.

### 3.6 Transaction Upload and Custody Matching

This is the daily entry point for trades. Its purpose is simple: no trade enters the books until it has been compared with the custodian. The screen shows the progress as five steps: Upload → Validate → Match → Review Exceptions → Commit. In the steps below, Upload is covered by Steps 1 to 3, Validate by “Checks on every file”, and Match, Review Exceptions and Commit by Steps 4 to 6. A date can be uploaded, matched and committed again as many times as needed. The first commit of a date adds its trades to our books. Each later commit first cleans up the date (its trades, and the holdings and cash of its clients) and then loads the latest files, so our books for a date always equal its latest files.

**Four tabs.** The Transaction Upload page has four tabs:

- **Equity** – shares, checked against the custodian. The five progress steps and the upload date are shown at the top of this tab. This section describes it.
- **Mutual Funds** – mutual fund files, committed without a custodian check (3.7).
- **Cash** – not available yet.
- **OPI/OPO** – shares or mutual fund units moved in (OPI) or out (OPO) from another system, through one upload for both, committed without a custodian check (3.8).
  **Step 1 – Pick the upload date.** The operator first chooses an upload date (today or earlier, never a future date). Every file uploaded is filed under this date. Two different upload dates are two separate sets of files, even for the same trade date. The Upload date starts as today’s date each time the page opens, on the Equity, Mutual Funds, TDS and OPI/OPO tabs. The operator changes it with the date picker when the files belong to another upload date. This saves picking the date every time.
- Each trade date has its own window: how many working days after the trade date (that day included) it can still be re-uploaded and re-committed. Saturdays and Sundays are not counted. Holidays are not counted yet.
- The operator picks the window on the Fund Accounting card, next to the date the file is for: T+1, T+2, T+3, T+150, or **Custom…** for any number from 1 to 150. T+150 is the default.
- The window can be changed until the date’s first commit. The first commit fixes it for good. After that the card shows the text instead of the dropdown, for example “Re-upload of 06-11-2026 is open till 11-11-2026 (T+3).”
- Only a committed date locks. A date that was never committed stays open, so a late file can still be booked.
- After its window, a committed date is locked for good: uploads, file removal, matching and **Commit** for that date are refused. Its trades stay booked as they are. The Commit section shows **Locked** for it.
- Example: on 13 November 2026 the operator uploads the file for 28 October 2026 and picks T+3. Last day = 28 October + 3 working days = 2 November, which has already passed. So the first commit is final, and the date locks straight after it. The commit confirmation says so before anything runs.
- Dates committed before windows could be chosen count as T+150.
  **Step 2 – Upload the custodian files.** For each trade date, the operator uploads the custodian’s deal file, choosing:
- the **scheme** it belongs to (picked from the list, or a new scheme typed in), and
- the **account type**, which decides the file layout: **Residential** or **NRE/NRO/NDPMS**. Mutual funds have no custodian file (3.7).
  **Uploading a custodian file again.** The new file’s lines are compared with the custodian files already stored for that date, scheme and account type. A line is the custodian’s own trade number, together with the client, ISIN and buy/sell.
- Every line is new – the file is added next to the stored files.
- Nothing is new or changed – the file is not stored, and the message says it is already uploaded.
- Anything else – the operator is asked to **Replace file** or **Cancel**. Keeping both files would count the repeated lines twice in the match.
- The operator is also asked when most rows look like stored rows under new trade numbers. A file exported again with new numbers would otherwise be counted twice.
- **Replace file** removes that date’s match results, so the date must be matched again. Our books are not changed.
  **Step 3 – Upload the PMS transaction file.** For the same trade date the operator uploads our own trade file. This tab takes the **Equity** file. The Mutual Funds file is uploaded on the Mutual Funds tab (3.7).

**Field mapping (first time for every layout).** Before a file is accepted, a Field Mapping window opens. The operator tells the system which column in the file holds each required field (client code, ISIN, trade date, buy/sell, quantity and so on), by picking from drop-down lists of the file’s own column names.

- Nothing is filled in automatically the first time. Every required field must be mapped by hand and must point to a real column.
- The one exception is Transaction Date on NRE/NRO/NDPMS files. These files have no date column, so the system fills it in with the trade date picked for the file, and every row takes that date. These files carry their own date in the first row (the header row), for example 20260909. That date must equal the trade date picked, or the file is rejected (see the checks below).
- One column can feed only one field.
- On the PMS transaction file, the three columns headed “filler” hold Sub Folio, Transaction Fee and Transaction Fee Service Tax. These three fields are optional: they may be left unmapped, and their cells may be blank.
- A mapping saved before these three fields existed gets them filled in with the three filler columns. The operator can change them.
- The PMS transaction file also has a Transaction ID column (each trade’s own unique number), mapped to Transaction ID. Every new order gets a new ID. The system uses it to tell a new trade from a changed one.
- **Add column** adds an extra column: a column of the file that has no standard field. The operator types a name for it and picks the column from the file. Up to five extra columns can be added. This works on the PMS transaction file only, not on the custodian files.
- An extra column’s values are stored with each trade. A new value on a later upload shows the trade as Changed.
- The mapping is saved and reused next time. If a later file has dropped or changed a mapped column, that field is cleared and shown in red, and the operator must fix it before uploading.
  **Checks on every file (Validate).** A file is rejected, with a clear message, when:
- it does not match the account type chosen (for example an NDPMS file uploaded as Residential) – this is caught as soon as the file is picked;
- a PMS transaction file has a TDS or Stamp Duty amount on a row – it is then a Mutual Funds file, and the message says to upload it on the Mutual Funds tab. Only mutual fund files report these deductions. This is caught as soon as the file is picked;
- a PMS transaction row has no rate, a rate that is not a number, or a negative rate. A rate of zero is allowed. Without a rate the trade would be booked at no cost;
- a Transaction Fee or Transaction Fee Service Tax is filled in but is not a number of zero or more;
- a row’s date is not the trade date chosen for that file (Residential files only);
- an NRE/NRO/NDPMS file’s own date, in its header row, is not the trade date chosen, or the header row has no readable date. For example, the operator picks 08-10-2026 but the file’s header row says 20261001 (1 October 2026), so the file is rejected. Without this check, the trades would be matched and booked on the wrong day;
- a value is the wrong kind, for example text where a quantity should be, or an invalid ISIN;
- a PMS transaction row has no Transaction ID;
- the same Transaction ID is on two rows with different values. The system cannot know which row is right;
- a Transaction ID is already booked on another trade date. An ID can be used only once;
- a row is a mutual fund trade: an ISIN starting with INF on exchange DIR. It belongs on the Mutual Funds tab. An INF ISIN on NSE or BSE is an exchange-traded fund, which is equity;
- a row is OPI or OPO: shares moved in or out from another system. It belongs on the OPI/OPO tab (3.8);
- the date is locked: it is past its last day for changes, or its commit is running or did not finish.
  **Rows that are not trades.** Some custodian files put a header row (the file date) before the trades and a trailer row (the number of trades) after them. A row with no ISIN, no quantity and no buy/sell is treated as one of these and skipped, so it does not stop the upload. A trade row that is missing only some of these is still rejected. On NRE/NRO/NDPMS files the header row is still read for its file date.

All dates in every file are converted to one standard form (year-month-day) before use, so different date styles in different files cannot cause a mismatch.

**Uploading the PMS file again (Add or Replace).** Every PMS file is compared, by Transaction ID, with the date’s trades in our books and the files uploaded since its last commit. Nothing is booked at upload. Our books change only at **Commit**.

- The first file of a date is taken as it is.
- None of the file’s IDs are booked for the date – the file is added to the date’s trades (Add).
- 90% or more of the date’s IDs are in the file – it is a full corrected file, and it replaces the date’s trades (Replace). Booked trades missing from it are removed.
- Anything in between – the operator chooses **Replace file** or **Add as extra file**, or **Cancel — do not upload**. Each choice shows how many trades the date will have.
- The operator is also asked when some trades of the date were booked before Transaction IDs existed, or when most rows look like booked trades under new IDs. Adding such a file would book the same trades twice.
- Example: 100 trades are booked for a date. A file of 149 rows holds 99 of the booked IDs and 50 new ones. Share = 99 ÷ 100 = 99%, so the file replaces the date: **trades after commit** = 149, and the 1 missing trade is removed.
- An extra file cannot remove a trade. To cancel a trade, upload the corrected full file.
- If Replace would remove more than 10% of the date’s trades, **Commit** asks a second time. A wrong or half file is the usual cause.
  **What the file will change.** Under the file, the screen shows how its trades compare with the date’s trades:

| Badge     | What it means                                                                                                                                                      |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Same      | The trade is already in the date’s list with the same values.                                                                                                     |
| Changed   | The Transaction ID is already there, but a value differs, for example the quantity or the account. The new file wins.                                              |
| New       | The Transaction ID is not there yet.                                                                                                                               |
| Duplicate | The trade is already in our books with the same Transaction ID and values. Export duplicates downloads them, and the screen says how many records will be updated. |
| Repeated  | The same trade is in the file more than once. It is kept once.                                                                                                     |
| Removed   | A trade in our books that the new file does not have (Replace only).                                                                                               |

**Step 4 – Match.** The operator clicks **Run FA vs Custody Matching**, ticks the trade dates to match and clicks the **Match** button. A date can be matched once it has custodian files (this is called Gate 1). A new PMS file is not needed: without one, the match checks the trades already in our books against the custodian files. The rules are:

- Every PMS row is first moved from its virtual code to its **actual code**, because that is the only level the custodian knows.
- The PMS side is the date’s final list: the trades in our books with the new files applied, each trade counted once. So the match checks the date as it will look after **Commit**.
- Rows are grouped and quantities added up by **actual code + ISIN + trade date + buy or sell**.
- Only the **quantity** is compared. Rate, brokerage, STT, amount, contract number and similar fields are shown for investigation but never decide a match.
- Mutual fund trades are left out. They are not reconciled (3.7).
  **Step 5 – Review exceptions.** Every difference becomes an exception of one of these types:

| Exception          | What it means                                                                                      |
| ------------------ | -------------------------------------------------------------------------------------------------- |
| Quantity mismatch  | Both sides have the trade, but the quantities differ.                                              |
| Missing in custody | Our books have the trade; the custodian does not.                                                  |
| Missing in FA      | The custodian has the trade; our books do not.                                                     |
| Date mismatch      | Same client, share and quantity, but the trade dates differ.                                       |
| Buy/sell mismatch  | Same client, share and quantity, but one side says buy and the other sell.                         |
| Unmapped code      | A client code in our file is not in the Client Master, so it could not be moved to an actual code. |

The exceptions are shown in a grid with filters, and the full list can be downloaded as a difference report.

**Several dates at once.** When the operator ticks several trade dates, the screen shows the result of every date together. The grid lists the exceptions of all of them, and **Export** downloads one difference report that covers every date. A date already matched with the same files is not run again; its earlier result is shown.

**Step 6 – Commit.** After the match, the Commit section shows each matched date with a **Commit** button. The button turns amber while match differences are still open. The confirmation states how many trades are removed and loaded, and how many differences are open. The decision is the operator’s.

- **First commit** – the date has no equity trades in our books yet. The trades are added, and the holdings and cash of their clients are updated.
- **Re-commit** – the date already has trades in our books. All its equity trades are removed, with the holdings and cash passbook of every affected client. Then the date’s final list is loaded, and holdings and cash are rebuilt. So our books for the date equal its latest files, and no trade is booked twice.
- Affected clients are every client and share of the date, in the old trades and in the new ones. A trade moved to another account or share is corrected on both.
- Example: 100 trades are booked for a date. A corrected file with 149 trades replaces them. **Commit** removes the 100 trades and loads the 149: **trades after** = 149. The holdings and cash of every client of that date are rebuilt from their first trade.
- Mutual fund trades and OPI/OPO entries of the same date are never touched (3.7, 3.8).
- Client and security master rows that a trade file added automatically, and that no trade uses any more, are removed. Rows loaded from the master files are never removed.
- A date with no new PMS file has nothing to load. It shows **Books checked**, because the match only checked our books.
- If a file changes after the match, **Commit** is refused until the date is matched again.
- Each date is committed on its own. While it runs, the date is locked: uploads, matching and **Commit** of that date are refused. The screen shows the step it is on.
- Only one import or commit runs at a time. While another one, or its holdings or cash update, is still running, the commit is refused, and the message says what is still running. Two running together could count the same trade twice in holdings, or lose cash entries.
- An update still running 3 hours after its import started is treated as stopped, and it no longer blocks a commit.
- If a commit stops part-way, the date shows **Could not finish**. **Try again** continues from the step where it stopped. Until then the date stays locked. A commit whose holdings and cash have not finished after 2 hours also shows **Could not finish**.
- When it finishes, the date shows **Committed**, with the number of trades and the number of clients rebuilt. The bell (3.24) shows each upload, match and commit.
- **Net rate** = rate + brokerage per share for a buy, or rate − brokerage per share for a sell. **Net amount** = quantity × net rate. The system always works these out; they are never read from the file.
- Example: a buy of 100 shares at ₹250.50 with ₹0.25 brokerage per share gives net rate ₹250.50 + ₹0.25 = **₹250.75** and net amount 100 × ₹250.75 = **₹25,075**.
- Sub Folio, Transaction Fee and Transaction Fee Service Tax are stored with each trade exactly as given.
- Account codes, ISINs and exchange codes are stored in capital letters, whatever case the file uses. This keeps one security under one ISIN in holdings and cash.
- Transaction Deletion (3.9) is not on the menu for now. A wrong trade is corrected by uploading the corrected file and committing the date again, within its window.
  **History.** The History section has two tables. **Consolidated files** lists, for every committed date, the final list of trades it was loaded from, for download. **Commit history** lists every commit, newest first: when it ran, the trade date, First commit or Re-commit, trades before and after, clients, files and status. A date committed twice has two rows.

### 3.7 Mutual Funds Transaction Upload

Mutual fund trades are uploaded on the **Mutual Funds** tab of the Transaction Upload page. It works like the Equity tab (3.6): a date can be uploaded and committed again, as often as needed, within its change window. There is no custodian file and no matching: mutual funds are not reconciled with the custodian. The operator uploads the file, checks its field mapping and commits it.

**Step 1 – Pick the dates.** The operator picks the **Upload date** at the top of the tab. Then, on the Fund Accounting card, the operator picks the date the file is for.

**Step 2 – Pick the change window.** Next to the date, the operator picks how long the date stays open: T+1, T+2, T+3, T+150 or Custom…. The rules are the same as on the Equity tab (3.6): the window can be changed until the date’s first commit, and only a committed date locks.

- The Mutual Funds tab keeps its own window for each trade date. A commit on the Equity tab never fixes or locks the Mutual Funds window of the same date, and a mutual fund commit never locks the Equity window. Mutual fund units are allotted a day or two after the order, so their file can arrive later than the Equity file.
- Example: for 10 November 2026 the Equity tab uses T+3 and the Mutual Funds tab uses T+150. Last day for equity = 10 November + 3 working days = 13 November. The mutual fund trades of that date can still be corrected long after that.
- Dates whose mutual fund trades were committed before windows existed count as T+150.
  **Step 3 – Upload the file.** The operator drops the mutual fund transaction file on the card. It has the 26 standard columns, with the ISIN under the heading SYMBOLCODE/ISIN CODE, and a Transaction ID (each trade’s own unique number). It also has TOTAL AMOUNT (the trade’s final amount), TDS and Stamp Duty columns. All three are optional in the mapping.

**Step 4 – Field mapping.** The Field Mapping window opens, as on the Equity tab. The mapping is saved and reused for the next file.

- The three columns headed “filler” are shown as filler/Sub Folio, filler/Transaction\_Fee and filler/Transaction\_Fee\_Service\_Tax. They are optional.
- **Add column** adds an extra column: a column of the file that has no standard field. The operator types a name for it and picks the column from the file. Up to five extra columns can be added.
- An extra column needs both a name and a column, or the mapping cannot be saved. Its values are stored with each trade, and the screen shows the name the operator typed.
  **Checks on the file.** A file is rejected, with a clear message, when:
- a row’s trade date is not the date chosen for the file;
- a row’s transaction type is not BY- or SQB (buy) or SL+ (sell). Holdings and cash work only with these codes;
- a rate is blank, not a number, or zero or less;
- a row has no Transaction ID, or the same Transaction ID is on two rows with different values, or a Transaction ID is already booked on another trade date. Each trade must have its own ID, or it could be booked twice or lost;
- the file has none of the TOTAL AMOUNT, TDS and Stamp Duty columns – it is then an Equity file, to be uploaded on the Equity tab;
- TOTAL AMOUNT is filled in but is not a number above zero, or Stamp Duty, TRANEXPENSE (STT) or TDS is filled in but is not a number of zero or more;
- the date is locked: it is past its window, or its commit is running or did not finish.
  **Uploading the file again (Add or Replace).** Every mutual fund file is compared, by Transaction ID, with the date’s mutual fund trades in our books and the files uploaded since its last commit. The rules are the same as on the Equity tab (3.6):
- The first file of a date is taken as it is.
- None of the file’s IDs are booked for the date – the file is added to the date’s trades (Add).
- 90% or more of the date’s IDs are in the file – it is a full corrected file, and it replaces the date’s trades (Replace).
- Anything in between – the operator chooses **Replace file** or **Add as extra file**, or **Cancel — do not upload**.
- The badges Same, Changed, New, Duplicate, Repeated and Removed show what the file will change (3.6). The amount, TDS, Stamp Duty and the extra columns count too: a new TOTAL AMOUNT or stamp duty on a trade shows it as Changed.
- Example: 20 mutual fund trades are booked for a date. A corrected file holds the same 20 Transaction IDs, and one trade’s stamp duty changed from ₹0.25 to ₹0.30. Share = 20 ÷ 20 = **100%**, so the file replaces the date: 19 Same and 1 Changed.
- × next to a file removes it. The operator confirms first. A file that is already committed can be removed too; its trades stay in our books. Deleting it from storage can take 1–2 minutes, and the bell then shows it as removed.
  **Step 5 – Commit.** The Commit section shows each trade date that has a mutual fund file on the card. When a new file is waiting, the date shows **Ready to commit**. The operator clicks **Commit** and confirms. The confirmation says how many trades are removed and loaded.
- First commit – the date has no mutual fund trades in our books yet. The trades are added, and the holdings and cash of their clients are updated.
- Re-commit – the date already has mutual fund trades in our books. All of them are removed, with the holdings and cash passbook of every affected client. Then the date’s final list is loaded, and holdings and cash are rebuilt.
- Equity trades of the same date are never touched, and an Equity commit never touches mutual fund trades. Each tab owns its own trades, so one tab cannot undo the other’s work.
- Example: 20 mutual fund trades and 300 equity trades are booked for a date. A corrected mutual fund file of 22 trades is committed. Mutual fund trades after = **22**; equity trades stay **300**.
- If Replace would remove more than 10% of the date’s mutual fund trades, Commit asks a second time.
- A date with no new mutual fund file shows **No new file**. There is nothing to commit.
- If a commit stops part-way, the date shows **Could not finish**. **Try again** continues from the step where it stopped. Until then the date stays locked.
- The bell (3.24) shows each upload, removal and commit. A commit shows as running until the trades are saved and holdings and cash have updated, then as finished or failed.
- Only one import or commit runs at a time, on any tab. Equity, Mutual Funds and OPI/OPO commits never run together, because they rebuild the same holdings.
  **History.** Commit history on this tab lists every mutual fund commit, newest first: the date, first commit or re-commit, trades before and after, clients and file. Equity commits are listed on the Equity tab only.

**TDS files.** The TDS file lists the tax (TDS, Tax Deducted at Source) taken on the date’s mutual fund sells, one TDI line and one TDO line per account. TDS files are uploaded on their own **TDS** tab of the Transaction Upload page, next to the Mutual Funds tab. The operator picks the Upload date at the top of the tab and the trade date the files are for, then drops one or more files at once or clicks **Browse**. The trade date cannot be later than today.

- The Field Mapping window opens for the first file, with its own fields. Broker acc id, Transaction type, Transaction date and AMT must be mapped. The other files picked with it are then uploaded straight away and checked against the same mapping. A file without one of these columns is rejected; the others are still kept.
- A date can take any number of TDS files. Every upload is kept; a new file never replaces an earlier one, even one with the same name. The date’s files are listed on the tab, each with its upload date. Clicking a file name downloads it, and × removes a file uploaded by mistake.
- Planned but not built yet: taking the TDS (the TDO line) off the client’s cash, only on sells of NRE, NRO and NDPMS accounts. Until then the TDS file does not change cash or holdings.
  **How the amount is decided.** When TOTAL AMOUNT is filled in, that amount is booked exactly as given. When it is blank, the system works it out:
- **Buy amount** = quantity × rate + stamp duty.
- **Sell amount** = quantity × rate − STT (the TRANEXPENSE column).
- **Net rate** = amount ÷ quantity.
- TDS is stored with the trade but does not change the amount. Amounts are kept to 4 decimal places.
- Example: a buy of 12.345 units at ₹100.50 with ₹0.06 stamp duty gives 12.345 × ₹100.50 + ₹0.06 = **₹1,240.7325**. A sell of 2.5 units at ₹101 with ₹0.25 STT gives 2.5 × ₹101 − ₹0.25 = **₹252.25**.
- Example with TOTAL AMOUNT: a buy of 200 units at ₹20 with TOTAL AMOUNT ₹4,000.50 is booked at **₹4,000.50**, and its net rate = ₹4,000.50 ÷ 200 = **₹20.0025**. With TOTAL AMOUNT blank and ₹0.20 stamp duty it is 200 × ₹20 + ₹0.20 = **₹4,000.20**. The file’s amount is the fund’s own figure, so it is not worked out again.
  **Which date counts.**
- Buy: the cash leaves the passbook on the trade date. The units are added to holdings on the settlement date.
- Sell: the units leave holdings on the trade date. The cash arrives in the passbook on the settlement date.
- Example: a buy dated 10 November 2026 that settles on 12 November 2026 takes the cash on 10 November. Holdings show the units from 12 November.
- The holding line of a mutual fund buy shows the settlement date as its date. The transaction book keeps the real trade date.
  **Cash.** The amount is already the final money moved. So the passbook takes it exactly, and STT is not taken off a second time (3.11).
- Every trade from this tab is marked as a mutual fund in the transaction book. Mutual fund rows already in the books from the opening data carry the same mark, so they follow the same date and cash rules when holdings or cash are worked out again.
- The passbook shows units as whole numbers (12.345 shows as 12). The cash amount and the holdings are exact. Showing the exact units in the passbook is planned but not built yet.

### 3.8 OPI/OPO Upload

OPI (shares in) and OPO (shares out) are entries that move shares between another system and our books, for example when a client’s account comes over from another PMS. They are uploaded on the **OPI/OPO** tab of the Transaction Upload page. One upload takes both kinds of file: shares (Equity) and mutual fund units (Mutual Funds). The system tells them apart by the file’s columns, so the operator never picks the kind. Each kind keeps its own file layout and field mapping. The tab works like the Mutual Funds tab (3.7): there is no custodian file and no matching. Unlike the other tabs, it works one file at a time, not one date at a time: a file may hold entries of many trade dates, and one Commit adds them all. There is no change window.

**Step 1 – Pick the upload date.** The operator picks the **Upload date** at the top of the tab. There is no date to pick on the card, because one file may hold many trade and settlement dates.

**Step 2 – Upload the file.** The operator drops the file on the card. An Equity file has the same 26 columns as the Equity PMS transaction file (3.6), but no Transaction ID column. A Mutual Funds file has the same 26 columns, with the ISIN under the heading SYMBOLCODE/ISIN CODE, then TDS and Stamp Duty at the end, and no Transaction ID column. Its rows may have different trade and settlement dates. ISINs are not checked: an Equity file may hold ISINs starting with INF as well as INE. The reason: entries moved from another system can include such securities, and only the file’s columns decide whether it is Equity or Mutual Funds. In a Mutual Funds file every row is taken as a mutual fund, whatever its exchange.

**Step 3 – Field mapping.** The system reads the file’s columns and opens the right Field Mapping window by itself. A file with TDS and Stamp Duty columns opens the Mutual Funds mapping, even when those columns are blank. Any other file opens the Equity mapping. The columns decide, not the values, because a file of units moved out may leave TDS and Stamp Duty empty. Each kind has its own mapping: the same fields as the Equity file, without Transaction ID, and for Mutual Funds also TDS and Stamp Duty. It is saved and reused for the next file of that kind, and it never changes any other mapping. Each file on the card shows whether it is Equity or Mutual Funds.

**Checks on the file.** Uploading only reads the file and saves it, so it is quick. A file is rejected, with a clear message, when:

- a row’s transaction type is not OPI or OPO. Every other trade belongs on the Equity or Mutual Funds tab;
- a row’s trade date or settlement date is blank or cannot be read. The cash settlement date may be blank, because OPI and OPO move no cash;
- the file cannot be read with the saved field mapping;
- in a Mutual Funds file, TDS, Stamp Duty or TRANEXPENSE is filled in but is not a number of zero or more;
- the file has no rows.
- The Equity tab rejects OPI and OPO rows and points to this tab. So the same entry can never be booked from two tabs.
  **Each file once.** There is no Add on this tab. If the operator uploads exactly the same file again (the same content, whatever its name), it is not kept straight away. While the earlier copy is not committed, the Field Mapping window asks whether to replace it. **Replace it** removes the earlier copy and keeps the new one. **Keep the stored file** keeps the earlier copy. Once the earlier copy is committed, the file is refused, because its entries are already in our books. So the same file never shows two Commit blocks. Before Commit, a wrong file can be removed with × and the right one uploaded. After Commit, the file stays on the card without ×. Two identical rows in one file are both kept, because each is its own entry.

**Step 4 – Commit.** The Commit section shows each OPI/OPO file on the card, with its number of entries, trade dates and clients. A waiting file shows **Ready to commit**. The operator clicks **Commit** and confirms.

- **Commit** – first the system checks that none of the file’s entries is already in our books, from either kind of file. An entry counts as the same when the account, ISIN, OPI/OPO, trade date, settlement date, quantity and rate all match. If any is found, Commit is refused and says how many. Otherwise all the file’s entries are added, whatever their dates, and the holdings of their clients and shares are updated once. Nothing already in our books is removed.
- A file is committed once. After that it shows **Committed**. Example: a file of 40 entries over 6 trade dates for 12 clients is one Commit: entries added = **40**, and the holdings of the 12 clients are updated.
- Equity and mutual fund trades of the same date are never touched. Each tab owns its own entries.
- The cash passbook is not changed. OPI and OPO move shares, not money.
- A client account or security that is new to the system is added to the client or security list automatically, as on the Equity tab. Its holdings start from zero. Most securities are already in the system; the accounts are often new, because their entries come from outside.
- If a commit stops part-way, the date shows **Could not finish**. **Try again** continues from the step where it stopped. Only one import or commit runs at a time, on any tab. The bell (3.24) shows each upload, removal and commit.
  **How holdings change.**
- **New holding** = old holding + OPI quantity − OPO quantity.
- OPI shares count from their settlement date, the day they actually arrive. They are added at the rate in the file, which becomes their cost. Mutual fund units also carry their stamp duty in the cost (see below).
- OPO shares leave on the trade date. The oldest shares go first (FIFO).
- An OPO larger than the holding takes the holding to 0. A holding is never negative.
- Example: a client holds 100 shares of a security. The file has an OPI of 50 shares and an OPO of 30 shares of the same security. New holding = 100 + 50 − 30 = **120**. The client’s cash balance does not change.
  **Mutual fund units (Mutual Funds file).** These rows are booked as mutual fund entries, with their TDS and Stamp Duty.
- **Cost of units moved in** = Quantity × Rate + Stamp Duty. Stamp duty is part of what the units cost, as on a mutual fund purchase (3.7).
- Example: an OPI of 100 units at ₹25 with ₹3.75 stamp duty. Cost = 100 × ₹25 + ₹3.75 = **₹2,503.75**, or ₹25.0375 per unit.
- Units moved out (OPO) leave on the trade date, oldest first, like shares.
- TDS is stored with the entry. It does not change the cost.
  **History.** Commit history on the tab lists every OPI/OPO commit, Equity and Mutual Funds files together, newest first: the date, the entries added, clients and file. Equity and mutual fund trade commits are listed on their own tabs.

### 3.9 Transaction Deletion

**Not on the menu for now.** Deleting trades would change dates that are locked for good after their change window (3.6). So corrections are made by re-uploading and re-committing the date instead. The rest of this section describes the screen for when it comes back. This screen removes trades that were committed by mistake, for example a few wrong rows of a file. It is meant for small corrections, not for taking out a whole file. Every deletion is kept in a history, so it is always clear what was removed and when.

**Finding the trades.** The operator picks a **Commit Date** (the day the trades were saved into our books, not the trade date or the settlement date). Each date shows how many rows were committed that day, newest first. The list can be narrowed by:

- ISIN or security name (part of the name is enough);
- security code;
- client code (the virtual code);
- transaction date and settlement date.
  The operator clicks **Apply** to show the trades, 10 to a page. **Clear** removes the filters.

**Marking rows.** Marking only greys a row out and labels it “To be deleted”. Nothing is removed until the operator confirms the delete.

- **✕** marks one row. Clicking it again undoes the mark.
- **Remove displayed** marks every row on the current page.
- **Mark All (N) for Removal** marks every row of that commit date that matches the filters, on all pages. The operator is asked to confirm first.
- **Reset** clears all marks.
- Changing the commit date or the filters also clears the marks.
  **Deleting.** The operator clicks **Delete marked rows**. A confirmation shows how many rows will be deleted and warns that this cannot be undone. Then:
- the trades are removed from our books (FA);
- each affected client’s holdings are worked out again from the remaining trades, for the shares that lost a trade (3.10);
- each affected client’s cash passbook is rebuilt from the remaining trades (3.11);
- a corrected file for those trade dates can then be uploaded and committed in Transaction Upload (3.6);
- the screen shows how many rows were deleted and for how many clients.
  The recalculation runs in the background and usually takes a few minutes. Until it finishes, those clients’ holdings and cash can look incomplete.

**Example.** A client holds 500 shares of a company. A buy of 80 shares at ₹1,600 was committed twice by mistake. The operator deletes the duplicate row. The holding is worked out again: **New holding** = 500 − 80 = **420**. The amount paid for the duplicate buy (80 × ₹1,600 = ₹1,28,000, plus charges) is added back to the client’s cash balance.

**What a delete does not change.** Corporate action records (bonus, split, merger, demerger and dividend) stay exactly as they were saved, even when the deleted trade is dated on or before their record date. Holdings are worked out again from the remaining trades and the saved corporate actions. If a deleted trade is dated on or before a corporate action’s record date, the operator must check that corporate action for the client, because its saved quantity was worked out on the old holding. Changing corporate actions after a delete is not available yet.

**Dividend cash.** A dividend credit is taken out of the cash passbook when a deleted buy is what made the client eligible for it: a deleted buy of that share is dated on or before the record date, and no remaining buy is. The dividend record itself stays as saved. If the corrected trade is uploaded again, the credit comes back at the next full cash rebuild.

**Limit.** One delete can remove at most 5,000 rows. For a bigger selection the screen asks the operator to narrow the filters and delete in parts. This keeps each delete quick and stops a very large removal by mistake.

**Deletion History.** At the bottom of the screen, **Deleted On** lists every date on which trades were deleted, with the number of rows. Picking a date shows the trades deleted that day, 10 to a page. The history cannot be changed. A deleted trade can only be brought back by uploading its file again and committing the date in Transaction Upload (3.6).

### 3.10 Holdings (how shares owned are worked out)

Holdings are worked out automatically from the committed trades and the applied corporate actions. Nobody types a holding in by hand.

**The FIFO rule (First In, First Out).** Every purchase creates a “lot”: a quantity bought at a price on a date. When shares are sold, the oldest lot is used up first, then the next oldest, and so on.

- Example: a client buys 100 shares at ₹10 in January and 100 at ₹12 in March, then sells 150 in June. The June sale uses all 100 January shares and 50 March shares. The client is left with 50 shares at ₹12.
- **Profit or loss on a sale** = sale proceeds − the cost of the lots used up.
- **Average cost (WAP)** = total cost of the shares still held ÷ number of shares still held.
- **Holding value** = shares held × average cost. **Market value** = shares held × latest closing price.
  **Which date counts.**
- A share purchase counts from its trade date. An opening position (OPI) and a mutual fund purchase (3.7) count from their settlement date, the day they actually arrive.
- A **sale** counts from its **trade date** (the day the sale was made).
- When several events fall on the same day, they are applied in this fixed order: normal trades, then split, then bonus, then demerger, then merger. Split comes before bonus so that bonus shares are never multiplied twice.
  **Fractions.** Normal trades may have decimal quantities (for example mutual fund units such as 5.533), and these are kept as they are. The computer cannot hold most decimals exactly, so each sum leaves a tiny leftover far after the decimal point (190.88 − 190 comes out as 0.8799999999999955). To stop these leftovers from growing, every quantity is rounded to 6 decimal places and every amount (cost, average price, profit or loss) to 4 decimal places at each step. Screens then show amounts rounded to 2 decimal places. For example, a client holds 190.88 units bought at ₹1,000 and sells 190: the system keeps **0.88 units** with a holding value of **₹880**, the same on every screen. This way the figures match a calculation done by hand. A fully sold share shows exactly 0. Holding exports, including consolidated totals across a client’s schemes, follow the same rule. The merger and demerger lot figures do not use this rounding yet.

**When holdings are updated.**

- After an Equity commit, the holdings of every client and share of that date are rebuilt from the very first trade (3.6). Corporate action records stay as saved.
- After a mutual fund commit, only the new trades are added on top of the existing holdings, for the clients and funds in that file.
- A mutual fund trade dated before trades already in the books (a late trade) is not added on top. That client’s holdings of that fund are rebuilt from the very first trade, so every later date includes it. Corporate action records stay as saved, as after a deletion (3.9).
- Example: a client holds 100 shares. The 9 September file (buy 50) is committed first, then the 7 September file (buy 20). The holdings are rebuilt: **holding on 8 September** = 100 + 20 = **120**, and **holding today** = 120 + 50 = **170**. Added on top, the 7 September buy would have shown 170 on 8 September.
- After a corporate action or an ISIN change, the holdings of the affected clients and shares are **rebuilt from the very first trade**, so the new event is placed correctly in time.
  **Holdings on a past date.** Any holding can be viewed “as on” a chosen date. The system replays the history up to that date, so the answer is what the client held at the end of that day.

### 3.11 Cash Balance (client passbook)

Every client account has a cash passbook, like a bank passbook. Each cash movement is one line, with the running balance after it.

**Money in** (balance goes up): sale proceeds, cash added by the client, dividends, interest and similar income.

**Money out** (balance goes down): purchase cost, cash withdrawn, and charges and fees booked in the trade file (each identified by its transaction code).

**Dates and charges.**

- Each passbook line keeps both the trade date and the settlement date.
- Money coming in is placed in date order by its **settlement date**, the day the money actually arrives.
- Money going out is placed in date order by its **trade date**, the day the commitment is made. This keeps the balance on the careful side.
- The client’s first cash deposit sets the opening balance of the passbook.
- STT (Securities Transaction Tax) is always taken from the balance: a sale adds the proceeds minus STT, and a purchase takes the cost plus STT. Mutual fund trades are the exception: their amount already includes STT, so it is not taken again (3.7).
- Dividends are added on the dividend’s **record date**, net of tax.
  **What the operator can do.** On the Cash Balance page the operator picks an account and can filter by share, date range or free text. The passbook can be exported for one client, or a closing balance for all clients can be exported as on a date.

The cash passbook is updated automatically after each trade commit and each dividend confirmation. An Equity commit rebuilds the whole passbook of every client of that date (3.6).

If a mutual fund commit brings a cash movement dated before lines already in the passbook (a late trade, or dates committed out of order), the client’s whole passbook is rebuilt from the first trade instead. Added at the end, the line would be left out of every later balance. Example: the balance is ₹1,00,000. The 9 September file (a purchase of ₹40,000) is committed first, then the 7 September file (a sale of ₹10,000, paid on 8 September). After the rebuild, **balance on 8 September** = ₹1,00,000 + ₹10,000 = **₹1,10,000**, and **balance after 9 September** = ₹1,10,000 − ₹40,000 = **₹70,000**.

### 3.12 Analytics (looking at one client or one share)

Analytics is the viewing screen. It never changes any data.

- **By account:** choose a client account and, if needed, an “as on” date. The screen shows each share held with quantity, average cost, holding value, last price and market value, plus a summary split into equity and cash.
- **By ISIN:** choose a share to see every account that holds it, with virtual code, actual code, quantity, average cost and market value.
- **Drill down:** clicking any row opens the full history of that share for that account: every buy, sell and corporate action, with the running holding after each.
- **Transaction tab:** the full list of an account’s trades, page by page, filterable by ISIN or security name.
  The Allocation and Performance tabs are placeholders and do not show data yet.

### 3.13 Corporate actions – common rules

A corporate action is an event announced by a company that changes what its shareholders own or pays them money. Every corporate action screen works the same way:

1. **Fill in the event:** pick the share (ISIN) from the Security Master, enter the ratio or rate, and enter the dates.
2. **Preview:** the system shows, for every affected client, the holding before, the effect of the event and the holding after. A preview changes nothing. For split, bonus and dividend, the preview can be exported. The file shows each client’s status and the difference: the shares added for split and bonus, and our dividend amount minus the custodian’s amount for dividend. Once every client is Received, the difference column is left out, because the event is fully booked.
3. **Check against the custodian** (split, bonus and dividend): the preview is compared with the custodian’s corporate action files.
4. **Apply:** the event is saved, and the holdings (and cash, for dividends) of the affected clients are updated in the background. The operator gets a notification when it finishes.
   **Two dates.** Each event has a **record date** and an **effective date**.

- The **record date** decides everything: who is eligible, how many shares they held, and where the event is placed in the holding history. A client must hold the share at the end of the record date to be eligible.
- The **effective date** (ex-date or issue date) is stored and shown on screens and reports only. It cannot be earlier than the record date.
  **No double booking.** The same event (same share, same record date, same ratio) cannot be applied twice for the same client.

**Two ways in.** Every corporate action screen has two tabs: **Manual** and **File upload**. Manual is the screen described above, where the operator fills in one event by hand. File upload starts from the custodian’s Ex-Entitlement file instead, so several shares of the same type can be handled together.

Split and bonus can be run over several shares at once from their File upload tab. Dividend lists its shares but is still done one at a time. Merger and demerger do not read the custodian file at all yet, so their File upload tab has nothing to list.

### 3.14 Custodian Upload (corporate action files)

This page holds the custodian’s two corporate action files, uploaded for a chosen date. The split, bonus and dividend screens read them for the custodian check.

| File                                        | What it tells us                                                                                                          | Used in       |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- | ------------- |
| **Ex-Entitlement file**               | What each client is **entitled to**: their holding on the record date and the shares or amount they should receive. | Stage 1 check |
| **Corporate Benefit Collection file** | What each client has **actually received**: shares or money credited, tax deducted and the date received.           | Stage 2 check |

Both files go through the same Field Mapping window as the trade files before they are accepted. The last five uploads of each file are kept for download.

**What the Ex-Entitlement file contains.** Below the upload boxes the page lists the corporate actions found in the file for the chosen date. There is one tab per type of action, with the number of events beside it. Under the tab there is one line per share, showing the ex date, the ratio, how many client accounts it affects and its status. The types come from the file’s own CA Type Descr column, so the page shows whatever the custodian sent.

**Apply** – opens that share in its own corporate action screen, on the Manual tab, with the share, the ratio and the dates already filled in. The operator checks the values and then presses Fetch Affected Accounts as usual. Nothing is saved until they do, because a wrong figure in the custodian file must not reach our books on its own.

**Apply all** – opens the same screen on the File upload tab, with every share of that type listed together, ready to be run as one batch.

A type the system has no screen for, such as buyback, is still listed, so the operator can see it is in the file. Its Apply button is switched off.

**Progress of this file.** Just below the upload boxes there is one bar per type of corporate action, showing how far its shares have got. Each bar is split into the shares already applied, those sent as receivable and waiting, and those not started, with the count beside each. The same three words appear against every share in the list below, so the operator can see at a glance what is left to do without opening each screen in turn.

A share whose ratio cannot be read from the file, and a type with no screen of its own, are shown as not checked rather than as not started, because the system cannot tell.

### 3.15 The two-stage custodian check (Receivable, then Received)

Split, bonus and dividend use a two-stage check, so that the books are updated only when the benefit has actually arrived.

**Stage 1 – Compare with the Ex-Entitlement file.** For each client (actual code) the system compares our holding on the record date and the shares or amount due with the custodian’s figures. A different record date blocks the comparison, because the two files would be about different events. A different ratio is shown as a warning only.

The operator then clicks **Send as Receivable**. Every client in the preview is marked **Receivable**: the benefit is due but not yet received. Clients found only in the custodian file are reported for investigation but not booked.

**Stage 2 – Compare with the Corporate Benefit Collection file.** For the Receivable clients, the system compares what we expect with what the custodian says was received. The operator then clicks **Confirm & Apply**. The client’s status changes to **Received**, the received date is saved, and the holdings or cash are updated.

Results in both stages use these labels: Matched, Quantity (or Amount) Mismatch, Missing in Custodian, Missing in FA, and Not in Benefit File. In stage 2, a client who was already Received earlier for the same event shows as Already Received, with no difference. There is nothing left to check for that client, so it is not counted as a break. Each comparison can be exported, and earlier comparisons are kept on the page.

**Several shares at once.** A split or a bonus can be run for several shares together, from the File upload tab of its screen. The batch does the same four steps in the same order, one share after another: compare with the Ex-Entitlement file, Send as Receivable, compare with the Corporate Benefit Collection file, then Confirm & Apply. Nothing is calculated differently, so running one share in a batch gives the same result as doing it by hand.

Before the batch starts, every share is checked against our own list of shares. If any one of them is not in that list the batch does not start at all, because applying an action to the wrong share cannot be undone. After that, a share that fails is left out of the steps that follow and is listed at the end; the others carry on.

The two steps that change our records, Send as Receivable and Confirm & Apply, each ask the operator to type a word before they run. Each share is applied on its own and the next one waits for it to finish, so two holdings rebuilds never run over the same client at once. Closing the browser stops the batch: the shares already done are done, and the rest simply do not start.

Every share still gets its own differential report, exactly as before. After each comparison step the operator can also build one report covering every share in the batch. There is no Bypass button on this tab: skipping the custodian checks stays a one-share-at-a-time decision.

**Temporary bypass.** For now, split and bonus can also skip both stages. This is for events where the custodian files are not available yet. After **Fetch Affected Accounts**, the operator clicks **Bypass & Apply Split** or **Bypass & Apply Bonus** and confirms the warning. The action is applied at once to every client in the preview, with no Ex-Entitlement or Benefit Collection file. Clients already marked Receivable change to Received, with no received date. Other clients show no status, like actions applied before the custodian check existed. The calculation is the same as with **Confirm & Apply**. The normal two-stage check stays available and is still the preferred way, because only it checks our figures against the custodian. Dividend has no bypass.

### 3.16 Split

In a split, each share is divided into more shares of lower face value. The total value does not change.

- **Inputs:** ISIN, ratio (“for every” X shares, “investor gets” Y shares), record date, effective date.
- **New holding** = old holding × Y ÷ X. For example, 100 shares on a 1-for-5 split become 500 shares.
- **Fractions are kept.** 3 shares on a 2-for-3 split become 4.5 shares.
- **Total cost does not change.** It is spread over the new number of shares, so the average cost per share goes down in the same proportion.
- Old buy lots are closed and replaced by the new, larger lots. Later sales use these new lots in FIFO order.
- The result per client (old holding and new holding) is saved so the split report can show it.
- If a bonus on the same share was applied after the split’s record date, it is recalculated, because it must now be based on the post-split holding.
- **A client found after the split is applied.** A trade dated before the record date may be uploaded after the split is applied. That client does not get the split automatically. The split screen then lists the client with no status and offers the custodian check again. The operator compares the files, clicks **Send as Receivable**, and then **Confirm & Apply**. Only the clients with no status are sent and updated. Clients already Received are not changed, so nobody gets the split twice.
- For example, a client who bought 40 shares before the record date of a 1-for-2 split is uploaded late. After **Confirm & Apply**, the client’s holding moves from 40 to **80** shares. Clients split earlier keep their holdings.
- **Bypass & Apply Split** applies the split without the custodian check (3.15). It is refused if the split is already applied.

### 3.17 Bonus

In a bonus issue the company gives extra shares free to existing shareholders.

- **Inputs:** ISIN, ratio (“bonus shares” X “for every held” Y), record date, effective date.
- **Bonus shares** = holding on the record date × X ÷ Y, **rounded down to a whole share**. For example, 125 shares on a 1-for-2 bonus give 62 bonus shares, not 62.5.
- Bonus shares are added as a new lot at **zero cost**, dated on the record date. So the client’s total cost stays the same and the average cost per share goes down.
- Clients who would get zero bonus shares are left out.
- The preview is grouped by actual code. Opening an actual code shows each of its virtual codes separately.
- **A client found after the bonus is applied.** A trade dated before the record date may be uploaded after the bonus is applied. That client does not get the bonus automatically. The bonus screen then lists the client with no status and offers the custodian check again. The operator compares the files, clicks **Send as Receivable**, and then **Confirm & Apply**. Only the clients with no status are sent and updated. Clients already Received keep their bonus shares, so nobody gets the bonus twice.
- For example, a client who bought 40 shares before the record date of a 1-for-2 bonus is uploaded late. After **Confirm & Apply**, the client gets **20** bonus shares, and the holding moves from 40 to 60.
- **Bypass & Apply Bonus** applies the bonus without the custodian check (3.15). It is refused if the bonus is already applied.
- Planned but not built yet: paying the fraction (for example the 0.5 share) to the client as cash.

### 3.18 Dividend

A dividend is a cash payment by the company per share held.

- **Inputs:** ISIN, dividend type (Interim, Final, Special or Interest), rate, unit (per share or per unit), ex-date, record date and payment date. Record date and payment date are mandatory.
- **Dividend amount (gross)** = shares held on the record date × rate.
- **Stage 1** also checks the rate and payment date against the Ex-Entitlement file.
- **Stage 2** checks the amount actually received: **our gross amount − tax deducted (from the custodian file) = amount received**.
- **On confirmation** the **net** amount (gross minus tax) is added to the client’s cash passbook, dated on the record date. When an actual code has several virtual codes, the tax is shared between them in proportion to their dividend amounts. The gross amount, the tax and the net amount are stored for each client and shown on the Dividend screen.
- Only clients that appear in the Benefit Collection file are paid. The rest stay Receivable and can be confirmed later, when a newer file shows their payment.
- Clients already paid for the same dividend, or present only on the custodian side, are always skipped.
- **A client found after the dividend is paid.** A trade dated before the record date may be uploaded after the dividend is paid. The dividend screen then lists that client with no status and offers the custodian check again. The operator compares the files, clicks **Send as Receivable**, and then **Confirm & Apply**. Only that client is sent and paid. Clients already paid show as Already Received, so nobody is paid twice.
- For example, a client who held 40 shares on the record date of a ₹2 dividend is uploaded late, and the custodian deducted ₹8 tax. After **Confirm & Apply**, the client’s cash goes up by **₹72** (40 × ₹2 = ₹80, less ₹8 tax).
- A dividend changes cash only. It never changes the number of shares.

### 3.19 Merger

In a merger, one or more old companies are absorbed into a new company. Shareholders of the old company receive shares of the new company, and the old shares are cancelled.

- **Inputs:** one or more old ISINs, the new ISIN with its code and name, Ratio 1 and Ratio 2, record date and effective date.
- The calculation is done **lot by lot**: for each buy lot of the old share, new shares = old quantity × Ratio 1 ÷ Ratio 2, **rounded down**.
- The **full cost** of each old lot moves to the new shares, so the new average cost = old lot cost ÷ new quantity. The original buy dates are kept, so FIFO order stays the same.
- **Shares of the new company already held.** A client may already hold shares of the new company before the merger, for example from an OPI or an earlier buy. The merger shares are added to them. **New holding** = shares of the new company already held + merger shares. For example, a client holds 50 shares of the new company and receives 660 merger shares: the new holding is **710**. A client with no shares of the new company starts from the merger shares alone, so 0 + 660 = **660**. The shares already held stay as their own lots with their own dates and cost, so FIFO still sells them first when they are older.
- A lot that would give zero new shares is marked and skipped in the preview.
- After the merger the old ISIN shows zero holding and is hidden from holding views and reports.
- The new ISIN is added to the Security Master if it is not there already.

### 3.20 Demerger

In a demerger, part of a company is separated into a new company. Shareholders **keep** their old shares and **also** receive shares of the new company.

- **Inputs:** old ISIN, new ISIN with its code and name, Ratio 1 and Ratio 2, effective date, record date, and the **percentage of cost to move** to the new company.
- Done lot by lot: new shares = old quantity × Ratio 1 ÷ Ratio 2, **rounded down**.
- **Cost is divided:** the chosen percentage of each lot’s cost moves to the new shares; the rest stays with the old shares. For example, with 30%, a lot that cost ₹1,000 becomes ₹700 of old-company cost and ₹300 of new-company cost.
- The old share quantity does not change; only its average cost goes down.
- The preview shows, per lot: old quantity, old average cost before and after, new quantity and new average cost.

### 3.21 Holding Comparison

Holding Comparison is the second safety check. Custody matching (3.6) checks each day’s trades; Holding Comparison checks the **end result**: do our holdings on a date agree with the custodian’s holding statement for that date? It only reports; it never changes any data.

1. **Pick a date.**
2. **Upload the custodian’s holding statement** for that date (through Field Mapping). Only four columns are required: client code, ISIN, quantity and as-of date.
3. **Generate FA holdings** for the date. The system works out every client’s holding as on that date, adds the virtual codes together under each actual code, and saves it as a snapshot file.
4. **Run Comparison.** It starts only when both the custodian file and the FA snapshot exist for the date.
   The comparison key is **actual code + ISIN**, and only the **quantity** is compared. Results are Quantity mismatch, Missing in custody or Missing in FA. A share fully sold in our books (holding 0) that the custodian does not list is not a difference. The screen shows the first ten differences; the full report is downloaded. Earlier custodian files, FA snapshots and reports stay listed for download.

### 3.22 Update ISIN

Companies sometimes change their ISIN, for example after a face value change. This page has two tools:

- **Rename ISIN:** replaces an old ISIN with a new one everywhere: trades, holdings, cash passbook, prices, every corporate action record and the Security Master. The holdings of the affected clients are then rebuilt. This runs in the background, and large books can take some time.
- **Apply new security details:** updates the security code and name for an existing ISIN in the Security Master and in the trade records.

### 3.23 Reports

The Reports page has one drop-down to choose the report. Each report is downloaded as a CSV file. Large reports run in the background and the operator is notified when the file is ready.

| Report                  | Options                                                                        | What it contains                                                                 |
| ----------------------- | ------------------------------------------------------------------------------ | -------------------------------------------------------------------------------- |
| Holdings – one account | Virtual code (scheme-wise) or actual code (consolidated), optional as-on date  | Each share held, quantity, average cost, holding value, last price, market value |
| Holdings – all clients | As-on date; scheme-wise or consolidated                                        | The same, for every client                                                       |
| Holdings – one share   | ISIN, optional as-on date                                                      | Every account holding that share, with virtual and actual code                   |
| Transactions            | Account, optional as-on date                                                   | Every trade of the account                                                       |
| Cash                    | One account with date range, or all clients as on a date                       | Passbook lines, or closing balances                                              |
| Corporate Action        | Date range; all events, or one type (split, bonus, dividend, merger, demerger) | The events in the range, or the effect on each client                            |
| Top Clients             | –                                                                             | Not available yet                                                                |

### 3.24 Dashboard and notifications

- The **Dashboard** is the home page. Its recent trades list shows live data; the summary cards and charts are placeholders for now.
- The **notification bell** follows every background job the operator starts: uploads, imports, corporate action applies, holdings generation and report exports. It shows whether each one is running, finished or failed, so the operator does not have to wait on the page.

## 4. Key business rules at a glance

These are the rules that matter most when checking whether the system did the right thing.

| Area                               | Rule                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Comparing with custodian           | Always at **actual code** level; all virtual codes of a client are added together first.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Trade matching                     | Key = actual code + ISIN + trade date + buy/sell. Only quantity is compared.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Holding matching                   | Key = actual code + ISIN. Only quantity is compared.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Committing trades                  | Only after matching has run. Open differences do not block, but the operator is warned. A date can be committed again: the first commit adds its trades; a re-commit removes the date’s equity trades, with the holdings and cash of its clients, and loads its latest files. Each date is committed on its own, and only one commit or import runs at a time.                                                                                                                                                                                                                                                                                                                                                        |
| Re-uploading trades                | Each trade has its own Transaction ID, which can be used only once. A PMS file holding none of the date’s IDs is added; one holding 90% or more of them replaces the date; anything in between is the operator’s choice. A custodian file is added, skipped or replaced by comparing its lines with the stored files.                                                                                                                                                                                                                                                                                                                                                                                                |
| Change window                      | Each trade date has its own window on each tab (Equity and Mutual Funds): T+1, T+2, T+3, T+150 (the default) or a custom 1–150 working days after the trade date, picked on the Fund Accounting card and fixed at the tab’s first commit of the date. Weekends are skipped; holidays are not counted yet. Only committed dates lock; after the window the date is locked for good. The OPI/OPO tab has no window.                                                                                                                                                                                                                                                                                                    |
| Mutual funds                       | Uploaded, re-uploaded (Add or Replace by Transaction ID) and committed again within the date’s own Mutual Funds window, like Equity but with no custodian check. A commit touches only mutual fund trades. Amount = TOTAL AMOUNT when it is filled in; otherwise buy amount = quantity × rate + stamp duty and sell amount = quantity × rate − STT. Units are added on the settlement date. TDS files are uploaded on the TDS tab and only kept for now.                                                                                                                                                                                                                                                           |
| OPI/OPO                            | Shares or mutual fund units moved in (OPI) or out (OPO) from another system are uploaded and committed only on the OPI/OPO tab, through one upload for both. A file with TDS and Stamp Duty columns is read as mutual fund units; any other file is read as shares (the Equity file layout). Cost of mutual fund units moved in = Quantity × Rate + Stamp Duty. No custodian check, no change window, no Transaction ID and no file date: one file may hold many dates. Commit is refused if any entry is already in our books; otherwise the whole file is committed once. A commit touches only OPI/OPO entries and rebuilds holdings; cash does not change. New holding = old holding + OPI − OPO, never below 0. |
| Deleting trades                    | Not on the menu for now (3.9). Only marked rows are deleted, at most 5,000 at a time. Holdings and cash of the affected clients are worked out again. Corporate action records stay as saved; only dividend cash earned through a deleted buy leaves the passbook. Every deleted trade is kept in the Deletion History. A corrected file for those dates can then be committed.                                                                                                                                                                                                                                                                                                                                        |
| Late trades                        | A trade dated before trades already in the books is never just added at the end. The client’s holdings of that share, and the client’s cash passbook, are rebuilt from the first trade.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Wrong file                         | A file that does not match the chosen account type is rejected as soon as it is picked. A PMS transaction file with a TDS or Stamp Duty amount is a Mutual Funds file, and is uploaded on the Mutual Funds tab; without one it is an Equity file.                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| Trade rate                         | Every PMS transaction row needs a rate; zero is allowed. Net rate and net amount are always calculated from rate, brokerage and quantity.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Dates                              | Every date is converted to year-month-day. Every row must carry the file’s trade date. NRE/NRO/NDPMS rows are given the trade date picked for the file, and the file’s own date in its header row must match it. Upload dates cannot be in the future.                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| FIFO                               | Oldest shares are sold first. Purchases and sales count from trade date. Opening positions (OPI) and mutual fund purchases count from settlement date.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Same-day order                     | Trades, then split, then bonus, then demerger, then merger.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Corporate action dates             | Record date drives all calculations; effective date is for display. Effective date cannot be before record date.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Rounding                           | Bonus, merger and demerger round new shares down to a whole share. Split keeps fractions. Normal trades keep their decimals. Every holding calculation rounds quantities to 6 decimals and amounts to 4 decimals at each step, and screens round to 2 decimals (never cut digits off), so all screens show the same figure.                                                                                                                                                                                                                                                                                                                                                                                            |
| Cost                               | Split and bonus keep total cost the same. Merger moves the whole cost to the new share. Demerger divides cost by the chosen percentage.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Merger holding                     | Merger shares are added to any shares of the new company the client already holds. A client who held none starts from the merger shares alone.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Dividend                           | Gross = holding on record date × rate. Cash credited = gross − tax, on the record date. Gross, tax and net are stored for each client. Clients missing from the Benefit Collection file stay Receivable and are not paid. Shares do not change.                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| Receivable to Received             | Split, bonus and dividend are booked only after the custodian’s Benefit Collection file confirms receipt. For now, split and bonus can skip this with the bypass button (3.15).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Cash                               | Money in on settlement date, money out on trade date, STT always deducted – except on mutual fund trades, whose amount already includes it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Duplicates                         | The same corporate action cannot be applied twice for the same client and record date.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Late client                        | A client found after a corporate action is applied gets it only through Send as Receivable and Confirm & Apply. Clients already Received are never changed, so nobody gets the action twice.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Filling in from the custodian file | Apply only fills the form in. The operator must check the values and press Fetch Affected Accounts, so a wrong figure in the custodian file cannot reach our books on its own.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| A share we do not know             | A batch does not start at all if any share in it is missing from our list of shares. Applying an action to the wrong share cannot be undone, so this is checked before anything is written.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| One share fails in a batch         | It is left out of the steps that follow and listed at the end. The other shares carry on, which is how an operator works through them by hand.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |

## 5. Glossary

| Term                              | Meaning                                                                                                                                                                                                                                                                                                          |
| --------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Actual Code                       | The code of one real client. The custodian knows clients by this code (also called UCC).                                                                                                                                                                                                                         |
| Already Received                  | A client listed again in a newer Benefit Collection file who was already confirmed for that corporate action. Shown without a difference and not treated as an error.                                                                                                                                            |
| Average cost (WAP)                | Total cost of shares held ÷ number of shares held.                                                                                                                                                                                                                                                              |
| Bhav Copy                         | The exchange’s daily file of closing prices.                                                                                                                                                                                                                                                                    |
| Change window                     | How long a trade date can still be re-uploaded and re-committed: a number of working days after the trade date, picked per date on each tab (Equity, Mutual Funds) and fixed at that tab’s first commit of the date. After that a committed date is locked for good on that tab. The OPI/OPO tab has no window. |
| Commit date                       | The day trades were saved into our books. Transaction Deletion finds trades by this date.                                                                                                                                                                                                                        |
| Consolidated file                 | The final list of a date’s trades, built at matching from our books and the new files. Commit loads this list.                                                                                                                                                                                                  |
| Corporate action                  | A company event that changes holdings or pays money: split, bonus, dividend, merger, demerger.                                                                                                                                                                                                                   |
| Corporate Benefit Collection file | Custodian file showing what each client actually received from a corporate action.                                                                                                                                                                                                                               |
| Custodian                         | The bank that holds the clients’ shares and keeps an independent record.                                                                                                                                                                                                                                        |
| Effective date / Ex-date          | The date the event takes effect in the market. Shown for information only.                                                                                                                                                                                                                                       |
| Ex-Entitlement file               | Custodian file showing what each client is entitled to from a corporate action.                                                                                                                                                                                                                                  |
| Exception                         | A difference found between our books and the custodian’s.                                                                                                                                                                                                                                                       |
| Extra column                      | A column of a trade file with no standard field. The operator names it in Field Mapping with Add column. Used on the Equity and mutual fund transaction files only; its values are stored with each trade.                                                                                                       |
| FA (Fund Accounting)              | Our own books, kept by this system.                                                                                                                                                                                                                                                                              |
| FIFO                              | First In, First Out: the oldest shares bought are the first ones sold.                                                                                                                                                                                                                                           |
| Field Mapping                     | Telling the system which column of a file holds which piece of information.                                                                                                                                                                                                                                      |
| ISIN                              | The 12-character code that identifies a share or fund.                                                                                                                                                                                                                                                           |
| Lot                               | One purchase: a quantity, a price and a date.                                                                                                                                                                                                                                                                    |
| Market value                      | Shares held × latest closing price.                                                                                                                                                                                                                                                                             |
| Net amount (dividend)             | The dividend minus the tax the custodian deducted. This is the cash credited to the client.                                                                                                                                                                                                                      |
| Net rate (trade)                  | The price per share including brokerage: rate plus brokerage per share for a buy, minus it for a sell. For a mutual fund trade it is the amount ÷ units.                                                                                                                                                        |
| NRE / NRO / NDPMS                 | Account types for non-resident clients; their custodian files have their own layout.                                                                                                                                                                                                                             |
| OPI / OPO                         | Transaction types for shares or mutual fund units moved in (OPI) or out (OPO) from another system, for example when an account comes over from another PMS. OPI adds shares or units; OPO takes them away.                                                                                                       |
| Re-commit                         | Committing a date that already has trades in our books. Its trades are removed and its latest files loaded, so nothing is booked twice.                                                                                                                                                                          |
| Receivable / Received             | A corporate action benefit that is due but not yet arrived, and one confirmed as arrived.                                                                                                                                                                                                                        |
| Record date                       | The date that decides who is eligible for a corporate action and on what holding.                                                                                                                                                                                                                                |
| Scheme                            | An investment strategy. Each scheme a client invests in has its own virtual code.                                                                                                                                                                                                                                |
| Settlement date                   | The date shares or money actually move after a trade.                                                                                                                                                                                                                                                            |
| Stamp duty                        | A small government charge on a mutual fund purchase or on mutual fund units moved in (OPI). It is added to the buy amount, and to the cost of the units moved in.                                                                                                                                                |
| STT                               | Securities Transaction Tax, charged on trades.                                                                                                                                                                                                                                                                   |
| TDS                               | Tax Deducted at Source. Stored with a mutual fund trade; it does not change the trade amount. A trade date’s TDS files are uploaded and kept on the TDS tab; taking the tax off cash is not built yet.                                                                                                          |
| Trade date                        | The date a trade is made.                                                                                                                                                                                                                                                                                        |
| Transaction ID                    | Each trade’s own unique number, in its own column of the transaction file. It tells a new trade from a changed one, and can be used only once.                                                                                                                                                                  |
| Transaction type                  | A short code that says what kind of entry a transaction is, for example BY- for a buy or MGF for management fees.                                                                                                                                                                                                |
| Upload date                       | The date the operator picks when uploading files; each upload date is its own set of files. It starts as today’s date.                                                                                                                                                                                          |
| Virtual Code                      | A client’s sub-account for one scheme. Trades, holdings and cash are kept at this level.                                                                                                                                                                                                                        |
