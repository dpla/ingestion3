Running DPLA Cultural Heritage ingests
----
 
- Helpful links and tools
- Scheduling 
- Running ingests on Vagrant EC2 instance 
- Running ingests locally 
- Exceptions / Usual ingests 

## Helpful links and tools
* [Hub ingest schedule](https://digitalpubliclibraryofamerica.atlassian.net/wiki/spaces/CT/pages/84969744/Hub+Re-ingest+Schedule)
* [Ingestion3 configuration](https://github.com/dpla/ingestion3-conf/)
* [xmll](https://github.com/dpla/xmll)
* [`screen` command](https://lazyprogrammer.me/tutorial-how-to-use-linux-screen/)
* [`vim` quickstart ](https://eastmanreference.com/a-quick-start-guide-for-beginners-to-the-vim-text-editor)
* [OhMyZsh `copyfile` plugin](https://github.com/ohmyzsh/ohmyzsh/tree/master/plugins/copyfile) 
* [jq](https://stedolan.github.io/jq/)
* [pyoaiharvester](https://github.com/dpla/pyoaiharvester)
* [vagrant](https://www.vagrantup.com/)
* [aws cli](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)
* s3cmd

## Scheduling email
Monthly scheduling emails are sent to the hubs a month before they are scheduled to be run. We have used a common template for those scheduling emails to remind folks about the Wikimedia project and available documentation.

```text
Good morning - 

Here is the ingest schedule for ____.

1. Going forward we will trying to run all ingests on the last week 
of the month. 

2. We have automated our search index rebuild process 
and have it scheduled to run on Thursday evenings. You can expect 
your records to be available online the Friday of the week your 
ingest is scheduled to run.

3. Please let us know number of records to expect in your harvest and 
if you are providing a file export to DPLA, please let us know when 
we can expect delivery of the data to your s3 bucket

4. If you are participating in our Wikimedia project we will try to 
run an upload of images into Wikimedia the week following your DPLA 
metadata ingest. If you have any questions about that project, please 
contact our Data Fellow, Dominic, at dominic@dp.la

5. Lastly - we have updated some of the documentation for our ingestion 
system to provide a high level overview of how we map, normalize, 
validate and enrich your metadata, available at 
https://github.com/dpla/ingestion3. This documentation also unpacks some of those 
summary/error messages you are all quite familiar with. Please let me know 
if you have any questions about those stages or documentation.

The Wikimedia uploads will happen sometime in ____.  Please let us know 
if anything needs to be updated and, if possible, the number of records 
we can expect in our harvest.


April 24-28th
- Hub A
- Hub B
```

## Running ingests on EC2 Vagrant box 
We use [Vagrant](https://www.vagrantup.com/) to build the EC2 instance and install all required dependencies for running metadata ingests.  

1. Bring up the Vagrant ingest box  
```shell
> cd ~/ingestion3
> vagrant up
```
2. Create the i3.conf file inside ingestion3/conf/ folder 
```shell
# run on local copy of i3.conf file
> copyfile ./ingestion3/confi/i3.conf
# run on Vagrant box
> vagrant ssh
> touch ~/ingestion3/conf/i3.conf
> vim ~/ingestion3/conf/i3.conf
# paste i3.conf file contents into this file
# save the file
```
3. Start screen sessions for each provider you need to harvest. This makes re-attaching to running screen sessions much easier.
```shell
> cd ~/ingestion3/
> screen -S gpo  
> i3-harvest gpo
# Detach from session Ctrl+A, d

# Re-attach to gpo session
> screen -xS gpo
```
4. Sync data back to s3
```shell
> cd ~/data/gpo
> aws s3 sync . s3://dpla-master-dataset/gpo/
```

5. Run `vagrant destroy` when the ingests are finished, the data has been synced to s3 and the instance is no longer needed. 

## Running ingests locally
Bringing up the Vagrant EC2 instance is not always required. You can run a lot of the ingests on your laptop to save $$$ and overhead. Typically, these would be low record count harvests. Providers like Maryland, Vermont, or Digital Virginias which have ~150,000 records. 

## Exceptions and unusual ingests
Not all ingests are fire and forget, some require a bit of massaging before we can successfully harvest their data.
### Firewalled endpoints
No hub currently needs a VPN or a local harvest. A few hubs restrict their endpoint by IP address and are handled on the ingest EC2: Indiana allowlists the EC2's own egress IP (`52.2.32.179`), and getty and njde are routed through a Tailscale exit node by `ingest.sh`. See [Firewalled endpoints](../../README.md#firewalled-endpoints) in the main README.

### Community Webs
Internet Archive Community Webs sends a SQLite database. From the repo root:

```shell
./venv/bin/python ingest_pipeline_python/special_cases/community-webs/copy_cw.py ~/Downloads/community-webs.sqlite3
```

This checks the file and copies it to S3. Then run the ingest on the newest copied file:

```shell
./venv/bin/python ingest_pipeline_python/special_cases/community-webs/launch_cw.py
```

This runs export, harvest, mapping, enrichment, JSON-L and the safety check on EC2, with Slack reporting each stage. When it finishes, it shows the counts and contacts and asks whether to sync the JSON-L to S3 and email the hub. If the >5% safety check blocked the run, it says so and asks the same question.

If you answer no or close the terminal, send later with `launch_cw.py --send`, or `--send --force` for a blocked run. No `i3.conf` edit is needed per delivery: `community-webs.harvest.endpoint` stays at `.../community-webs/originalRecords/`.

See [scripts/SCRIPTS.md](../../scripts/SCRIPTS.md) for `community-webs-export.sh` and `community-webs-ingest.sh` options.
### Digital Virginias
Digital Virginias uses [multiple Github repositories](https://github.com/dplava) to publish their metadata. We need to clone these repos in order to harvest their metadata. This is a handy invocation to clone all the repositories for a Github account. 

```shell
> cd ./data/virginias/originalRecords/20230425/
> curl -s https://[GITHUB_USER]:@api.github.com/orgs/dplava/repos\?per_page\=200 | jq ".[].ssh_url" | xargs -n 1 git clone
> zip -r -X ./dva-20230426.zip .
```

Then execute the harvest after updating the `virginas.harvest.endpoint` value in `i3.conf`

### Primo hubs (Getty, Mississippi)
The Ex Libris Primo Search API caps how deep one query can page — 2,999 records
for Getty, 500 for Mississippi — so an offset-paging harvest silently returns the
first page or three **and reports success**. That is how a 98% Getty shortfall
reached production in February 2026.

Both hubs are therefore harvested by `PrimoRefreshHarvester`, in three steps:
it **slices** the hub's set into pieces one query can page and reads them, it
**looks up** by id every record it already knows that slicing did not return,
and it **compares** the count with the hub's published total. Nothing special
to run — `./scripts/ingest.sh <hub>` handles it. A hub needs only its view in `i3.conf`, and its
base query if it publishes less than the whole view (plus
`harvest.discovery.partitionBaseFacets` when that query narrows the view, or `harvest.discovery.alwaysFacets` to leave out
something a query cannot name: see the settings table in
[scripts/SCRIPTS.md](../../scripts/SCRIPTS.md)); how to look a record up, how deep a query may page and
whether the set can be sliced at all are worked out against the tenant on each
run. Getty's cannot be sliced, so it is harvested by lookups alone. The detail
is in [scripts/SCRIPTS.md](../../scripts/SCRIPTS.md) under "Primo hubs".

Things to know:

- **The seed is automatic.** It is the newest completed harvest under
  `$DPLA_DATA/<hub>/harvest/` plus every id banked under
  `$DPLA_DATA/<hub>/discovery/`, by discovery and by slicing. Each ingest's
  output seeds the next one.
- **An id that is not found is asked for again.** It goes on
  `<hub>/discovery/_NOT_FOUND.tsv` and is looked up by each later harvest until
  it is found. Nothing is retired automatically.

  **A hub whose set cannot be sliced (Getty) must be given
  `<hub>.harvest.seed` explicitly for its first run** — a harvest activity
  directory, or a newline-delimited id file ending `.txt` or `.ids`. Remove it
  once a harvest has completed. A hub that can be sliced needs none.
- **New records come from slicing where the hub can be sliced, and from
  discovery everywhere.** `scripts/discover.sh` asks the tenant's `newrecords`
  facet for the last 90 days of additions and banks the ids. It runs weekly
  from GitHub Actions for hubs with `harvest.discovery.enabled = true`, and
  every harvest runs it once before looking anything up.
- **The record count is checked against the hub's published total.** The
  harvester reads `info.total` for `harvest.query` at the end of the run. Up to
  the tolerance short — 0.5% unless `harvest.lookup.maxShortfall` sets another —
  logs a `<HUB> TALLY GAP` warning; more than that fails the harvest.
  `<HUB> TALLY NOT VERIFIED` means the total could not be read and the count was
  not compared. A total of zero fails the harvest, usually at the start: the
  tenant is not answering the hub's query. Re-run when it does.
  The published total, the number harvested and the gap are written to the
  harvest's `_MANIFEST`, shown in the Slack "harvest complete" message and
  reported to the hub in the summary email under "Harvest Completeness".
- **Requests are rationed.** Ex Libris gives each hub's institution a daily
  allowance shared with the library's own systems (Mississippi 200,000, MWDL
  520,000, Getty 1,000,000; resets at midnight GMT). The harvester stops with a
  quota error while `harvest.quota.reserve` (default 20,000) requests are left.
  Re-run after midnight GMT.
- **`SLICING INCOMPLETE` is a warning, not a failure.** Some slices could not be
  read in full; the lookups cover every id already held.
- **A `DISCOVERY GAP`, `DISCOVERY INCOMPLETE` or `DISCOVERY FAILED` warning means
  the harvest is not complete**, even though it did not fail.
- **This is a workaround.** On a hub that cannot be sliced, `newrecords` only
  sees records that are new to Primo, so a record that already existed and was
  later added to what the hub publishes to DPLA is never discovered; the tally
  check is the only thing that notices. On a hub that merges duplicate-looking
  records, the merged ones are hidden from search and from the published
  total, and are found only when a record that was read names them.
  A gap above the tolerance fails the harvest, a smaller one is only a
  `TALLY GAP` warning, and neither happens if the total could not be read. It
  limits drift; it does not prevent it or guarantee completeness. Ex Libris has said
  the cap will not be lifted, so the only real fix is the hub providing a bulk feed.

### Tennessee delta ingests
When Tennessee lists only some sets to re-harvest (changed and new sets, usually
in a GitHub issue on `DigitalLibraryofTennessee/DLTN_XSLT`), run a delta ingest
instead of a full harvest. It harvests just those sets, keeps every other set
from the last harvest, and runs the rest of the pipeline on the result.

Put the sets in `DELTA_SETS` at the top of the script, then:

```shell
./scripts/harvest/tn-delta-ingest.sh --dry-run
./scripts/harvest/tn-delta-ingest.sh
```

Use the setSpec names exactly as the endpoint lists them; the script stops on
any it doesn't. It warns about new sets that aren't in `tn.harvest.setlist`:
the next full harvest will drop them unless they're added to i3.conf. Details: [scripts/SCRIPTS.md](../../scripts/SCRIPTS.md)
under "tn-delta-ingest.sh".

### NARA
Please see the [NARA specific documentation](README_NARA.md)

### Smithsonian
Please see the [Smithsonian specific documentation](README_SMITHSONIAN.md)
 
### Common errors
A list of common errors seen during ingests.
#### Zip file bug 
If you see this error in a file harvest stacktrace there is a bug when loading zip files created on Windows.

```shell
java.lang.IllegalArgumentException: Size must be equal or greater than zero: -1
    at org.apache.commons.io.IOUtils.toByteArray(IOUtils.java:505)
```
The easiest solution is simply to unzip and zip the file OSX using command line tools and then rerun the ingest
```shell
> unzip target.zip
> zip -r -X ./target-20230426.zip .
```