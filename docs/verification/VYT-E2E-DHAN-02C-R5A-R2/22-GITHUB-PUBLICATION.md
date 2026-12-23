# Publication and immutable references

Implementation and permanent tests are in [08cda87a9e31c0aeffd153edc39c118c7067ed30](https://github.com/vishalsgite/Market-Broker-Data-Cluster/commit/08cda87a9e31c0aeffd153edc39c118c7067ed30). The immediate child adds project documentation and the complete R2 evidence. This report is part of that child. Obtain the exact evidence object with the commands below to avoid embedding a circular self-reference.

~~~powershell
$path='docs/verification/VYT-E2E-DHAN-02C-R5A-R2/22-GITHUB-PUBLICATION.md'
$rev=git log -1 --format=%H --diff-filter=A -- $path
git log -2 --format=%H $rev
git diff --name-status 2f047cd36ff02823e232d37f34b0ee1744f84d90 $rev
git ls-remote --heads origin
git rev-list --left-right --count main...origin/main
~~~

The only authorized destination is vishalsgite/Market-Broker-Data-Cluster main. Publication requires normal fast-forward push, fetch and an independent detached checkout of the remote object. In that checkout run both verifier modes. The post-push result and exact links are recorded in the owner handoff. A report inside the commit cannot itself attest to a subsequent network operation.

inputs.sha256 covers the 1,127 final build inputs. Report 20 covers the changed implementation, tests, migration and project documents outside the self-inventoried package. checksums.sha256 covers every evidence file except itself. All hashes normalize CRLF to LF. Git authenticates the selected tree through its object identity. Historical report trees remain unchanged.
