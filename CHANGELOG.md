# Changelog

## [0.1.50](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.49...v0.1.50) (2026-12-09)


### Features

* MONICA format 2 requests with parameter sets by content hash ([5e8cf3b](https://github.com/zalf-rpm/mas_python_common/commit/5e8cf3bcbbf2f85e17464fb304029124eeeccab5))

## [0.1.49](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.48...v0.1.49) (2026-09-15)


### Features

* add ConnectionManager regression tests and a pixi test task ([4381a86](https://github.com/zalf-rpm/mas_python_common/commit/4381a86b2fea3f6578fdf3efae3cf7ea3b02ff72))


### Bug Fixes

* ConnectionManager closing connections while still in use ([f865750](https://github.com/zalf-rpm/mas_python_common/commit/f86575041f1d0dd45f60ab6b23dc06767345bc28))

## [0.1.48](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.47...v0.1.48) (2026-09-03)


### Bug Fixes

* duplicate line ([743459b](https://github.com/zalf-rpm/mas_python_common/commit/743459b32e695521a4907d1fc195a53c4db30ff7))
* x ([810cdfd](https://github.com/zalf-rpm/mas_python_common/commit/810cdfd0ed802900fa9d5945f9d478ad1e859b66))

## [0.1.47](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.46...v0.1.47) (2026-06-05)


### Features

* switch to hatchling and hope it builds ([57ca0de](https://github.com/zalf-rpm/mas_python_common/commit/57ca0de036cba15fc61cec92e1592d384829211e))

## [0.1.46](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.45...v0.1.46) (2026-05-29)


### Features

* fixed issues with schema casting and schema loading returns struct, interface, enum ([92a5482](https://github.com/zalf-rpm/mas_python_common/commit/92a54825d6aec78dba1f2873ad3f76ee88f4ad8d))


### Bug Fixes

* add environment to basedpyright config so pycharm can properly use it without the plugin ([096ba28](https://github.com/zalf-rpm/mas_python_common/commit/096ba289e44c90b5afe16d28bcdb08dc059a0c2b))
* further specify idea project settings and the enablement of ruff and pyright ([af7a4c3](https://github.com/zalf-rpm/mas_python_common/commit/af7a4c3bf145f2cde8fb4e334793958603e31144))
* refactor pyproject toml to match the other zalfmas python repos and match pixi standards ([1a95edc](https://github.com/zalf-rpm/mas_python_common/commit/1a95edcf5bb2fd286bf925c0a83d347b053f4666))
* set correct environment in pycharm (maybe exclude this stuff from git idk) ([c859575](https://github.com/zalf-rpm/mas_python_common/commit/c8595755472f7c9ab540e1e9c3ef856c0f6cd87d))

## [0.1.45](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.44...v0.1.45) (2026-05-28)


### Features

* make get_fbp_attr return also casted types ([eb6c98d](https://github.com/zalf-rpm/mas_python_common/commit/eb6c98d7ca15ba9acead7c446550fa6e17ef3c47))
* use bundled schema with new accessors for schema retrieval ([7c6043a](https://github.com/zalf-rpm/mas_python_common/commit/7c6043af17ed34437c64b1e1beeb1ba71bfc21a7))

## [0.1.44](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.43...v0.1.44) (2026-05-27)


### Features

* also support capnproto built in types and primitives ([2924715](https://github.com/zalf-rpm/mas_python_common/commit/2924715bb6c24f207d1c32d22efe2cf2c63325a6))

## [0.1.43](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.42...v0.1.43) (2026-05-27)


### Features

* add small helper to extract schema from content type string containing the id ([89206c4](https://github.com/zalf-rpm/mas_python_common/commit/89206c405977577b4bc5a813fcdd221dde2b5b1d))
* replace tomli with build in tomllib ([2d477d0](https://github.com/zalf-rpm/mas_python_common/commit/2d477d0c4162c5e5d83632b6cb680d881a613b8d))


### Bug Fixes

* proper check for new_index ([1e47811](https://github.com/zalf-rpm/mas_python_common/commit/1e478118979f372cff75235131b11176d2b294ae))

## [0.1.42](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.41...v0.1.42) (2026-05-05)


### Features

* add more type annotations and some guard to improve maintainability of code ([b9e7956](https://github.com/zalf-rpm/mas_python_common/commit/b9e79568080ff983014413cea1ab97f2e914df3f))

## [0.1.41](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.40...v0.1.41) (2026-03-27)


### Features

* load_capnp_module works again, but only with modules like mas.schema.geo.geo_capnp and in path ([046ffdd](https://github.com/zalf-rpm/mas_python_common/commit/046ffdd522e2a21f7b49fb3a1e5d956f00d7d462))

## [0.1.40](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.39...v0.1.40) (2026-03-23)


### Features

* allowed for single digit utm zones ([783649d](https://github.com/zalf-rpm/mas_python_common/commit/783649d61982b09546e8fe92f77d97a7d983f4f7))

## [0.1.39](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.38...v0.1.39) (2026-02-24)


### Features

* added pixi ([0d38cab](https://github.com/zalf-rpm/mas_python_common/commit/0d38cab8b05a781c55e243f6a1c06a8c6ed550ad))

## [0.1.38](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.37...v0.1.38) (2026-01-30)


### Bug Fixes

* deps allow pandas 3.0 ([3eb1cf7](https://github.com/zalf-rpm/mas_python_common/commit/3eb1cf74e2c24d172753cbd9515ce77d5c633267))

## [0.1.37](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.36...v0.1.37) (2025-11-25)


### Bug Fixes

* ignore port &lt;= 0 during sturdy ref creation ([dcdef2e](https://github.com/zalf-rpm/mas_python_common/commit/dcdef2ea80f66e65306b54ef1a196829857354c7))

## [0.1.36](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.35...v0.1.36) (2025-11-21)


### Features

* support ssl connections ([9b004d2](https://github.com/zalf-rpm/mas_python_common/commit/9b004d2c4f605fa1af0a9e0fa45fbc75e7f01d67))

## [0.1.35](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.34...v0.1.35) (2025-11-19)


### Features

* switch imports from standart schemas to schemas with stubs ([8c1c993](https://github.com/zalf-rpm/mas_python_common/commit/8c1c9939c20540394fa53c63ed3a0e72ccd69487))
* use zalfmas schemas with stubs and update connect function annotation ([4c527d7](https://github.com/zalf-rpm/mas_python_common/commit/4c527d7bf5c98d4f7c381eed161aa9a7f8d1645c))

## [0.1.34](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.33...v0.1.34) (2025-10-27)


### Features

* **deps:** bump psutils and other minor bumps ([2089f2d](https://github.com/zalf-rpm/mas_python_common/commit/2089f2d22bd749853bfde80f0bceb9215a45d470))

## [0.1.33](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.32...v0.1.33) (2025-10-27)


### Features

* **deps:** allow python 3.13 and bump minimum pycapnp to 2.1 accordingly ([8edd2f1](https://github.com/zalf-rpm/mas_python_common/commit/8edd2f189d5189c574d3128c58f21cbe55e33883))

## [0.1.32](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.31...v0.1.32) (2025-10-24)


### Features

* more flush=True ([c57b519](https://github.com/zalf-rpm/mas_python_common/commit/c57b5191ce564daf7215dece10b9b04a6f4c8ae7))

## [0.1.31](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.30...v0.1.31) (2025-10-23)


### Features

* added connect to gateway option ([ede1a07](https://github.com/zalf-rpm/mas_python_common/commit/ede1a070dd8998e7512e18cbcefb19c9455d8066))

## [0.1.30](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.29...v0.1.30) (2025-09-11)


### Features

* new import logic ([#10](https://github.com/zalf-rpm/mas_python_common/issues/10)) ([ac97e69](https://github.com/zalf-rpm/mas_python_common/commit/ac97e69a512e143ffd0f3be0ec66383dc8ad97a7))

## [0.1.29](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.28...v0.1.29) (2025-08-29)


### Features

* (docs): add git example ([3eed1b0](https://github.com/zalf-rpm/mas_python_common/commit/3eed1b0ecd993f0a0481822f4bd19546fbad4d22))
* add and configure release-please action ([#3](https://github.com/zalf-rpm/mas_python_common/issues/3)) ([735ecde](https://github.com/zalf-rpm/mas_python_common/commit/735ecde7f8a60005415cc7f56dc685eb17a7c0da))
* add possibility to add a default config path ([#2](https://github.com/zalf-rpm/mas_python_common/issues/2)) ([8d4a440](https://github.com/zalf-rpm/mas_python_common/commit/8d4a440284aa399d19e93940e1ad063cb27bcc9d))
* **CD:** release on pypi instead of test.pypi ([42f27a5](https://github.com/zalf-rpm/mas_python_common/commit/42f27a558a1d130581927c820fdda054a68885a3))
* **format&lint:** install configure and run ruff check and format ([8cfc270](https://github.com/zalf-rpm/mas_python_common/commit/8cfc270ff636244de40de96ad3300a9e5eaa924a))
* **format&lint:** install configure and run ruff check and format ([864e687](https://github.com/zalf-rpm/mas_python_common/commit/864e687b181b3fa465768f072fe9201104690f66))
* switch to pep-621 compliant pyproject.toml storing project metadata under [project] ([2edbf6b](https://github.com/zalf-rpm/mas_python_common/commit/2edbf6b1838a77f8e43953f720be598a388c3d18))
* switch to pep-621 compliant pyproject.toml storing project metadata under [project] ([4f781f3](https://github.com/zalf-rpm/mas_python_common/commit/4f781f36a6b1bb60d9e0a952b0439ef93ad7a5b9))


### Bug Fixes

* make content-type of readme explicit ([67b8029](https://github.com/zalf-rpm/mas_python_common/commit/67b8029395333ca0b8b0dbbe7069f25b4fc04d0d))
* remove duplicate settings key ([ddb5c89](https://github.com/zalf-rpm/mas_python_common/commit/ddb5c89433090e0d36011c68764fbd063c302850))
* revert git and local file example to use package manger specific setting ([020b94e](https://github.com/zalf-rpm/mas_python_common/commit/020b94e1af3796db3df263f3a86257e02c1387ab))
* skip existing and print verbose output ([7f6e819](https://github.com/zalf-rpm/mas_python_common/commit/7f6e819853a50868426deccbf33c1d0891be6c20))
* try and put something into the README.md ([4260b92](https://github.com/zalf-rpm/mas_python_common/commit/4260b928baf256fbe1fc3b7eb428b37cde36dbb4))
* **version:** pin version to latest manual pypi release ([c0195ba](https://github.com/zalf-rpm/mas_python_common/commit/c0195ba637fc1431f9791a1aedc63b21adf262b7))

## [0.1.26](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.25...v0.1.26) (2025-08-22)


### Bug Fixes

* try and put something into the README.md ([4260b92](https://github.com/zalf-rpm/mas_python_common/commit/4260b928baf256fbe1fc3b7eb428b37cde36dbb4))

## [0.1.25](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.24...v0.1.25) (2025-08-22)


### Bug Fixes

* make content-type of readme explicit ([67b8029](https://github.com/zalf-rpm/mas_python_common/commit/67b8029395333ca0b8b0dbbe7069f25b4fc04d0d))

## [0.1.24](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.23...v0.1.24) (2025-08-22)


### Bug Fixes

* skip existing and print verbose output ([7f6e819](https://github.com/zalf-rpm/mas_python_common/commit/7f6e819853a50868426deccbf33c1d0891be6c20))

## [0.1.23](https://github.com/zalf-rpm/mas_python_common/compare/v0.1.22...v0.1.23) (2025-08-22)


### Features

* (docs): add git example ([3eed1b0](https://github.com/zalf-rpm/mas_python_common/commit/3eed1b0ecd993f0a0481822f4bd19546fbad4d22))
* add and configure release-please action ([#3](https://github.com/zalf-rpm/mas_python_common/issues/3)) ([735ecde](https://github.com/zalf-rpm/mas_python_common/commit/735ecde7f8a60005415cc7f56dc685eb17a7c0da))
* add possibility to add a default config path ([#2](https://github.com/zalf-rpm/mas_python_common/issues/2)) ([8d4a440](https://github.com/zalf-rpm/mas_python_common/commit/8d4a440284aa399d19e93940e1ad063cb27bcc9d))
* switch to pep-621 compliant pyproject.toml storing project metadata under [project] ([2edbf6b](https://github.com/zalf-rpm/mas_python_common/commit/2edbf6b1838a77f8e43953f720be598a388c3d18))
* switch to pep-621 compliant pyproject.toml storing project metadata under [project] ([4f781f3](https://github.com/zalf-rpm/mas_python_common/commit/4f781f36a6b1bb60d9e0a952b0439ef93ad7a5b9))


### Bug Fixes

* revert git and local file example to use package manger specific setting ([020b94e](https://github.com/zalf-rpm/mas_python_common/commit/020b94e1af3796db3df263f3a86257e02c1387ab))
