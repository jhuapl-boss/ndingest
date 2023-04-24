from setuptools import setup, find_packages
import os


def list_files(directory):
    paths = []
    for (path, _, filenames) in os.walk(directory):
        for filename in filenames:
            paths.append(os.path.join(path, filename))
    return paths

test_files = list_files('test')

setup(
    name='ndingest',
    version='1.0.0',
    url='https://github.com/jhuapl-boss/ndingest',
    #package_dir={'': 'ndingest'},
    packages=find_packages(exclude=['test*']),
    package_data={
        'ndingest.settings': ['settings.ini.apl', 'settings.ini.test'],
        'ndingest.nddynamo.schemas': ['boss_tile_index.json'],
        'ndingest.nddynamo': ['README.md']
    },
    data_files=[
        ('ndingest/nddynamo/schemas', ['ndingest/nddynamo/schemas/boss_tile_index.json']),
        ('ndingest/test/', test_files)
    ],
    python_requires='>=3.6, <4',
    install_requires=['boto3'],
    extras_require={
        'test': ['moto', 'pytest'],
    },
)
