
## Overview

| Image reference | `expense-tracker-web:latest`        | `expense-tracker-web:latest`        |
|-----------------|---------------------------|---------------------------|
| - digest        | `5680125f7b83` | `6d32ac61c9b4` |
| - tag           | `latest` | `latest` |
| - vulnerabilities | <img alt="critical: 2" src="https://img.shields.io/badge/critical-2-8b1924"/> <img alt="high: 8" src="https://img.shields.io/badge/high-8-e25d68"/> <img alt="medium: 12" src="https://img.shields.io/badge/medium-12-fbb552"/> <img alt="low: 42" src="https://img.shields.io/badge/low-42-fce1a9"/> <img alt="unspecified: 5" src="https://img.shields.io/badge/unspecified-5-lightgrey"/> | <img alt="critical: 2" src="https://img.shields.io/badge/critical-2-8b1924"/> <img alt="high: 2" src="https://img.shields.io/badge/high-2-e25d68"/> <img alt="medium: 5" src="https://img.shields.io/badge/medium-5-fbb552"/> <img alt="low: 28" src="https://img.shields.io/badge/low-28-fce1a9"/> <img alt="unspecified: 5" src="https://img.shields.io/badge/unspecified-5-lightgrey"/> |
| - platform | linux/amd64 | linux/amd64 |
| - size | 76 MB | 59 MB (-17 MB) |
| - packages | 159 | 142 (-17) |
| **Base Image** | `python:3.11-slim`<br/>also known as:<br/>• <code>3.11-slim-trixie</code> | `python:3.11-slim`<br/>also known as:<br/>• <code>3.11-slim-trixie</code> |
| - vulnerabilities | <img alt="critical: 2" src="https://img.shields.io/badge/critical-2-8b1924"/> <img alt="high: 8" src="https://img.shields.io/badge/high-8-e25d68"/> <img alt="medium: 11" src="https://img.shields.io/badge/medium-11-fbb552"/> <img alt="low: 40" src="https://img.shields.io/badge/low-40-fce1a9"/> <img alt="unspecified: 5" src="https://img.shields.io/badge/unspecified-5-lightgrey"/> | <img alt="critical: 2" src="https://img.shields.io/badge/critical-2-8b1924"/> <img alt="high: 4" src="https://img.shields.io/badge/high-4-e25d68"/> <img alt="medium: 10" src="https://img.shields.io/badge/medium-10-fbb552"/> <img alt="low: 29" src="https://img.shields.io/badge/low-29-fce1a9"/> <img alt="unspecified: 5" src="https://img.shields.io/badge/unspecified-5-lightgrey"/> |

<details><summary><strong>Environment Variables</strong> (2 changes)</summary>

> * `±` 2 changed
> * _3 unchanged_


```diff
 GPG_KEY=A035C8C19219BA821ECEA86B64E628F8D684696D
 LANG=C.UTF-8
 PATH=/usr/local/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
-PYTHON_SHA256=272179ddd9a2e41a0fc8e42e33dfbdca0b3711aa5abf372d3f2d51543d09b625
+PYTHON_SHA256=91bcdebfdde239a003ae93738a7fce0f9230fee5c4bc2b86f6e6e8c6f98aabe8
-PYTHON_VERSION=3.11.15
+PYTHON_VERSION=3.11.16
```


</details>

<details><summary><strong>Labels</strong> (1 changes)</summary>

> * `±` 1 changed
> * _2 unchanged_


```diff
 com.docker.compose.project=expense-tracker
 com.docker.compose.service=web
-com.docker.compose.version=5.1.1
+com.docker.compose.version=5.3.1
```


</details>

<details><summary><strong>Config</strong> (1 changes)</summary>

> * `±` 1 changed
> * _2 unchanged_


```diff
 cmd=gunicorn --timeout 180 --access-logfile - --error-logfile - -b 0.0.0.0:8000 wsgi:app
-user=
+user=app
 workdir=/app
```


</details>

<details ><summary><strong>Policies</strong> (2 improved, 0 worsened)</summary>

**Health score:** `expense-tracker-web:latest` D (50%) → `expense-tracker-web:latest` B (78%)

| Policy Name | `expense-tracker-web:latest` | `expense-tracker-web:latest` | Change | Standing |
|-------------|---------------|--------------------|--------|---|
|Default non-root user | :warning: | :white_check_mark: | -1 | Improved |
|No copyleft licenses | :warning: 364 | :warning: 364 |  | No Change |
|No fixable critical or high vulnerabilities | :warning: 6 | :white_check_mark: | -6 | Improved |
|No high-profile vulnerabilities | :white_check_mark: | :white_check_mark: |  | No Change |
|No outdated base images | :white_check_mark: | :white_check_mark: |  | No Change |
|No unapproved base images | :white_check_mark: | :white_check_mark: |  | No Change |
|Supply chain attestations | :warning: 2 | :warning: 2 |  | No Change |

</details>


<details><summary><strong>Packages and Vulnerabilities</strong> (29 package changes and 27 vulnerability changes)</summary>

> * :heavy_plus_sign: 1 packages added
> * :heavy_minus_sign: 16 packages removed
> * :infinity: 12 packages changed
> * 129 packages unchanged


> * :heavy_check_mark: 27 vulnerabilities removed
<details><summary>Changes for packages of type <code>deb</code> (6 changes)</summary>
<table>
	<tr>
		<th></th>
		<th valign="top">Package</th>
		<th valign="top">Version<br/><code>expense-tracker-web:latest</code></th>
		<th valign="top">Version<br/><code>expense-tracker-web:latest</code></th>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>base-files</strong></td>
		<td valign="top"><code>13.8+deb13u5</code></td>
		<td valign="top"><code>13.8+deb13u6</code></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>liblzma5</strong></td>
		<td valign="top"><code>5.8.1-1</code></td>
		<td valign="top"><code>5.8.1-1+deb13u1</code></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>libssl3t64</strong></td>
		<td valign="top"><code>3.5.6-1~deb13u1</code></td>
		<td valign="top"><code>3.5.6-1~deb13u2</code></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>openssl</strong></td>
		<td valign="top"><code>3.5.6-1~deb13u1</code></td>
		<td valign="top"><code>3.5.6-1~deb13u2</code></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 4" src="https://img.shields.io/badge/H-4-e25d68"/> <img alt="medium: 1" src="https://img.shields.io/badge/M-1-fbb552"/> <img alt="low: 11" src="https://img.shields.io/badge/L-11-fce1a9"/> <!-- unspecified: 0 --></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 0" src="https://img.shields.io/badge/H-0-lightgrey"/> <img alt="medium: 0" src="https://img.shields.io/badge/M-0-lightgrey"/> <img alt="low: 1" src="https://img.shields.io/badge/L-1-fce1a9"/> <!-- unspecified: 0 --><br/><img atl="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey?labelColor=lightgrey"/><img atl="high: -4" src="https://img.shields.io/badge/H---4-2e7f74?labelColor=lightgrey"/><img atl="medium: -1" src="https://img.shields.io/badge/M---1-2e7f74?labelColor=lightgrey"/><img atl="low: -10" src="https://img.shields.io/badge/L---10-2e7f74?labelColor=lightgrey"/><!-- unspecified: 0 --></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (15):</strong><br/><ul><li><img alt="high : CVE--2026--45447" src="https://img.shields.io/badge/CVE--2026--45447-lightgrey?label=high%20&labelColor=e25d68"/></li><li><img alt="high : CVE--2026--7383" src="https://img.shields.io/badge/CVE--2026--7383-lightgrey?label=high%20&labelColor=e25d68"/></li><li><img alt="high : CVE--2026--9076" src="https://img.shields.io/badge/CVE--2026--9076-lightgrey?label=high%20&labelColor=e25d68"/></li><li><img alt="high : CVE--2026--34180" src="https://img.shields.io/badge/CVE--2026--34180-lightgrey?label=high%20&labelColor=e25d68"/></li><li><img alt="medium : CVE--2026--42766" src="https://img.shields.io/badge/CVE--2026--42766-lightgrey?label=medium%20&labelColor=fbb552"/></li><li><img alt="low : CVE--2026--45446" src="https://img.shields.io/badge/CVE--2026--45446-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--45445" src="https://img.shields.io/badge/CVE--2026--45445-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--42770" src="https://img.shields.io/badge/CVE--2026--42770-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--42769" src="https://img.shields.io/badge/CVE--2026--42769-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--42768" src="https://img.shields.io/badge/CVE--2026--42768-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--42767" src="https://img.shields.io/badge/CVE--2026--42767-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--42764" src="https://img.shields.io/badge/CVE--2026--42764-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--34183" src="https://img.shields.io/badge/CVE--2026--34183-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--34182" src="https://img.shields.io/badge/CVE--2026--34182-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2026--34181" src="https://img.shields.io/badge/CVE--2026--34181-lightgrey?label=low%20&labelColor=fce1a9"/></li></ul></td>
		<td valign="top"></td>
	</tr><tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>openssl-provider-legacy</strong></td>
		<td valign="top"><code>3.5.6-1~deb13u1</code></td>
		<td valign="top"><code>3.5.6-1~deb13u2</code></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>xz-utils</strong></td>
		<td valign="top"><code>5.8.1-1</code></td>
		<td valign="top"><code>5.8.1-1+deb13u1</code></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 0" src="https://img.shields.io/badge/H-0-lightgrey"/> <img alt="medium: 0" src="https://img.shields.io/badge/M-0-lightgrey"/> <img alt="low: 1" src="https://img.shields.io/badge/L-1-fce1a9"/> <!-- unspecified: 0 --></td>
		<td valign="top"></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (1):</strong><br/><ul><li><img alt="low : CVE--2026--34743" src="https://img.shields.io/badge/CVE--2026--34743-lightgrey?label=low%20&labelColor=fce1a9"/></li></ul></td>
		<td valign="top"></td>
	</tr>
</table>
</details>
<details><summary>Changes for packages of type <code>generic</code> (1 changes)</summary>
<table>
	<tr>
		<th></th>
		<th valign="top">Package</th>
		<th valign="top">Version<br/><code>expense-tracker-web:latest</code></th>
		<th valign="top">Version<br/><code>expense-tracker-web:latest</code></th>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>python</strong></td>
		<td valign="top"><code>3.11.15</code></td>
		<td valign="top"><code>3.11.16</code></td>
	</tr>
	
</table>
</details>
<details><summary>Changes for packages of type <code>pypi</code> (22 changes)</summary>
<table>
	<tr>
		<th></th>
		<th valign="top">Package</th>
		<th valign="top">Version<br/><code>expense-tracker-web:latest</code></th>
		<th valign="top">Version<br/><code>expense-tracker-web:latest</code></th>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>autocommand</strong></td>
		<td valign="top"><code>2.2.2</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>backports-tarfile</strong></td>
		<td valign="top"><code>1.2.0</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>click</strong></td>
		<td valign="top"><code>8.4.1</code></td>
		<td valign="top"><code>8.4.2</code></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>flask</strong></td>
		<td valign="top"><code>3.1.0</code></td>
		<td valign="top"><code>3.1.3</code></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 0" src="https://img.shields.io/badge/H-0-lightgrey"/> <img alt="medium: 0" src="https://img.shields.io/badge/M-0-lightgrey"/> <img alt="low: 2" src="https://img.shields.io/badge/L-2-fce1a9"/> <!-- unspecified: 0 --></td>
		<td valign="top"></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (2):</strong><br/><ul><li><img alt="low : CVE--2026--27205" src="https://img.shields.io/badge/CVE--2026--27205-lightgrey?label=low%20&labelColor=fce1a9"/></li><li><img alt="low : CVE--2025--47278" src="https://img.shields.io/badge/CVE--2025--47278-lightgrey?label=low%20&labelColor=fce1a9"/></li></ul></td>
		<td valign="top"></td>
	</tr><tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>importlib-metadata</strong></td>
		<td valign="top"><code>8.0.0</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>inflect</strong></td>
		<td valign="top"><code>7.3.1</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>jaraco-collections</strong></td>
		<td valign="top"><code>5.1.0</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>jaraco-context</strong></td>
		<td valign="top"><code>5.3.0</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 1" src="https://img.shields.io/badge/H-1-e25d68"/> <img alt="medium: 0" src="https://img.shields.io/badge/M-0-lightgrey"/> <img alt="low: 0" src="https://img.shields.io/badge/L-0-lightgrey"/> <!-- unspecified: 0 --></td>
		<td valign="top"></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (1):</strong><br/><ul><li><img alt="high : CVE--2026--23949" src="https://img.shields.io/badge/CVE--2026--23949-lightgrey?label=high%20&labelColor=e25d68"/></li></ul></td>
		<td valign="top"></td>
	</tr><tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>jaraco-functools</strong></td>
		<td valign="top"><code>4.0.1</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>jaraco-text</strong></td>
		<td valign="top"><code>3.12.1</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>more-itertools</strong></td>
		<td valign="top"><code>10.3.0</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>packaging</strong></td>
		<td valign="top"><code>26.2</code></td>
		<td valign="top"><code>26.3</code></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>pip</strong></td>
		<td valign="top"><code>24.0</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 0" src="https://img.shields.io/badge/H-0-lightgrey"/> <img alt="medium: 4" src="https://img.shields.io/badge/M-4-fbb552"/> <img alt="low: 1" src="https://img.shields.io/badge/L-1-fce1a9"/> <!-- unspecified: 0 --></td>
		<td valign="top"></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (5):</strong><br/><ul><li><img alt="medium : CVE--2025--8869" src="https://img.shields.io/badge/CVE--2025--8869-lightgrey?label=medium%20&labelColor=fbb552"/></li><li><img alt="medium : CVE--2026--6357" src="https://img.shields.io/badge/CVE--2026--6357-lightgrey?label=medium%20&labelColor=fbb552"/></li><li><img alt="medium : CVE--2026--3219" src="https://img.shields.io/badge/CVE--2026--3219-lightgrey?label=medium%20&labelColor=fbb552"/></li><li><img alt="medium : CVE--2026--8643" src="https://img.shields.io/badge/CVE--2026--8643-lightgrey?label=medium%20&labelColor=fbb552"/></li><li><img alt="low : CVE--2026--1703" src="https://img.shields.io/badge/CVE--2026--1703-lightgrey?label=low%20&labelColor=fce1a9"/></li></ul></td>
		<td valign="top"></td>
	</tr><tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>platformdirs</strong></td>
		<td valign="top"><code>4.2.2</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_plus_sign:</td>
		<td valign="top"><strong>pygments</strong></td>
		<td valign="top"></td>
		<td valign="top"><code>2.20.0</code></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>pytest</strong></td>
		<td valign="top"><code>8.3.5</code></td>
		<td valign="top"><code>9.0.3</code></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 0" src="https://img.shields.io/badge/H-0-lightgrey"/> <img alt="medium: 1" src="https://img.shields.io/badge/M-1-fbb552"/> <img alt="low: 0" src="https://img.shields.io/badge/L-0-lightgrey"/> <!-- unspecified: 0 --></td>
		<td valign="top"></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (1):</strong><br/><ul><li><img alt="medium : CVE--2025--71176" src="https://img.shields.io/badge/CVE--2025--71176-lightgrey?label=medium%20&labelColor=fbb552"/></li></ul></td>
		<td valign="top"></td>
	</tr><tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>setuptools</strong></td>
		<td valign="top"><code>79.0.1</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 0" src="https://img.shields.io/badge/H-0-lightgrey"/> <img alt="medium: 1" src="https://img.shields.io/badge/M-1-fbb552"/> <img alt="low: 0" src="https://img.shields.io/badge/L-0-lightgrey"/> <!-- unspecified: 0 --></td>
		<td valign="top"></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (1):</strong><br/><ul><li><img alt="medium : CVE--2026--59890" src="https://img.shields.io/badge/CVE--2026--59890-lightgrey?label=medium%20&labelColor=fbb552"/></li></ul></td>
		<td valign="top"></td>
	</tr><tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>tomli</strong></td>
		<td valign="top"><code>2.0.1</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>typeguard</strong></td>
		<td valign="top"><code>4.3.0</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td valign="top">:infinity:</td>
		<td valign="top"><strong>typing-extensions</strong></td>
		<td valign="top"><code>4.15.0</code></td>
		<td valign="top"><code>4.16.0</code></td>
	</tr>
	<tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>wheel</strong></td>
		<td valign="top"><code>0.45.1</code></td>
		<td valign="top"></td>
	</tr>
	<tr>
		<td colspan="2"></td>
		<td valign="top"><img alt="critical: 0" src="https://img.shields.io/badge/C-0-lightgrey"/> <img alt="high: 1" src="https://img.shields.io/badge/H-1-e25d68"/> <img alt="medium: 0" src="https://img.shields.io/badge/M-0-lightgrey"/> <img alt="low: 0" src="https://img.shields.io/badge/L-0-lightgrey"/> <!-- unspecified: 0 --></td>
		<td valign="top"></td>
	</tr><tr>
		<td colspan="2"></td>
		<td valign="top"><strong>Removed vulnerabilities (1):</strong><br/><ul><li><img alt="high : CVE--2026--24049" src="https://img.shields.io/badge/CVE--2026--24049-lightgrey?label=high%20&labelColor=e25d68"/></li></ul></td>
		<td valign="top"></td>
	</tr><tr>
		<td valign="top">:heavy_minus_sign:</td>
		<td valign="top"><strong>zipp</strong></td>
		<td valign="top"><code>3.19.2</code></td>
		<td valign="top"></td>
	</tr>
	
</table>
</details>
</details>
