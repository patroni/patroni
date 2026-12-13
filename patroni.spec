# -*- mode: python -*-

block_cipher = None


def hiddenimports():
    import sys
    sys.path.insert(0, '.')
    try:
        import patroni.dcs
        import patroni.postgresql.mpp
        return patroni.dcs.dcs_modules() + patroni.postgresql.mpp.iter_mpp_modules()
    finally:
        sys.path.pop(0)


def resources():
    import os
    res_dir = 'patroni/postgresql/available_parameters/'
    exts = set(f.split('.')[-1] for f in os.listdir(res_dir))
    return [(res_dir + '*.' + e, res_dir) for e in exts if e.lower() in {'yml', 'yaml'}]


for name, script in (('patroni', 'patroni/__main__.py'), ('patronictl', 'patronictl.py')):
    a = Analysis([script],
                 pathex=[],
                 binaries=None,
                 datas=resources(),
                 hiddenimports=hiddenimports(),
                 hookspath=[],
                 runtime_hooks=[],
                 excludes=[],
                 win_no_prefer_redirects=False,
                 win_private_assemblies=False,
                 cipher=block_cipher)

    pyz = PYZ(a.pure, a.zipped_data, cipher=block_cipher)

    exe = EXE(pyz,
        a.scripts,
        a.binaries,
        a.zipfiles,
        a.datas,
        name=name,
        debug=False,
        strip=False,
        upx=True,
        console=True)
