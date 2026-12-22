# -*- encoding: utf-8 -*-
#
# Copyright © 2017 Red Hat, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.
import os
import subprocess
import sys

import fixtures

from gnocchi.tests import base


class BinTestCase(base.BaseTestCase):
    def test_gnocchi_config_generator_run(self):
        with open(os.devnull, 'w') as f:
            subp = subprocess.Popen(['gnocchi-config-generator'], stdout=f)
        self.assertEqual(0, subp.wait())

    def test_api_log_file_name_when_loaded_as_module(self):
        conf_file = os.path.join(self.useFixture(fixtures.TempDir()).path,
                                 "gnocchi.conf")
        with open(conf_file, "w") as f:
            f.write("[indexer]\nurl = postgresql://localhost/gnocchi\n")
        log_dir = self.useFixture(fixtures.TempDir()).path
        subprocess.check_call([
            sys.executable, "-c",
            "from gnocchi.cli import api; api.prepare_service()",
            "--config-file", conf_file, "--log-dir", log_dir])
        self.assertEqual(["gnocchi-api.log"], os.listdir(log_dir))
