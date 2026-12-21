from pathlib import Path
import re
import unittest
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
GROUP = 'container-integration'


class ContainerBoundaryTest(unittest.TestCase):
    def test_local_and_ci_checks_cover_each_migration_and_container_boundary(self):
        migrations = {path.relative_to(ROOT).as_posix() for path in (ROOT / 'sql').glob('migration-*-test.py')}
        self.assertIn('sql/migration-v11-test.py', migrations)
        for script in ('scripts/verify-all.ps1', 'scripts/verify-all.sh', '.github/workflows/ci.yml'):
            commands = (ROOT / script).read_text(encoding='utf8').splitlines()
            python = [line.split() for line in commands if re.match(r'^\s*(?:& )?python3? -B ', line)]
            with self.subTest(script=script):
                self.assertEqual(set(), migrations - {arg for command in python for arg in command})
                modules = {arg for command in python if 'unittest' in command for arg in command}
                self.assertIn('scripts.test_container_boundary', modules)

    def test_build_contexts_match_maven_inputs_and_runtime_artifacts(self):
        project = ET.parse(ROOT / 'pom.xml')
        modules = {node.text for node in project.findall('./{*}modules/{*}module')}
        self.assertIn('mall-common', modules)
        source = {'pom.xml', 'config/checkstyle/checkstyle.xml', 'config/spotbugs/exclude.xml'}
        for module in modules:
            source.update({f'{module}/pom.xml', f'{module}/src/**'})
        runtime = {f'{module}/target/*.jar' for module in modules if module != 'mall-common'}
        for filename, permitted in [
            ('.dockerignore', source),
            ('Dockerfile.local.dockerignore', runtime),
        ]:
            with self.subTest(filename=filename):
                rules = (ROOT / filename).read_text(encoding='utf-8').splitlines()
                self.assertEqual('**', rules[0])
                self.assertCountEqual(['!' + entry for entry in permitted], rules[1:1 + len(permitted)])
                self.assertFalse(any(rule.startswith('!') for rule in rules[1 + len(permitted):]))
                for entry in permitted:
                    if entry.endswith('*.jar'):
                        self.assertTrue((ROOT / entry.split('/')[0] / 'pom.xml').is_file())
                    else:
                        required = (ROOT / filename).parent / entry.removesuffix('/**')
                        self.assertTrue(required.exists(), required)

    def test_unit_selector_and_explicit_names_cannot_enroll_container_tests(self):
        project = ET.parse(ROOT / 'pom.xml').getroot()
        ns = {'p': 'http://maven.apache.org/POM/4.0.0'}
        plugins = {plugin.findtext('p:artifactId', namespaces=ns): plugin.find('p:configuration', ns)
                   for plugin in project.findall('p:build/p:pluginManagement/p:plugins/p:plugin', ns)}
        unit = plugins['maven-surefire-plugin']
        integration = plugins['maven-failsafe-plugin']
        self.assertEqual(GROUP, unit.findtext('p:excludedGroups', namespaces=ns))
        self.assertEqual('**/*IT.java', unit.findtext('p:excludes/p:exclude', namespaces=ns))
        self.assertEqual('**/*IT.java', integration.findtext('p:includes/p:include', namespaces=ns))
        self.assertNotIn(GROUP, integration.findtext('p:excludedGroups', default='', namespaces=ns))
        self.assertEqual('1', integration.findtext('p:forkCount', namespaces=ns))
        self.assertEqual('true', integration.findtext('p:reuseForks', namespaces=ns))

    def test_every_integration_suite_has_a_class_level_container_tag(self):
        suites = list(ROOT.glob('mall-*/src/test/java/**/*IT.java'))
        self.assertTrue(suites)
        for suite in suites:
            with self.subTest(file=suite.name):
                source = suite.read_text(encoding='utf-8')
                tag = re.search(r'^@Tag\("' + GROUP + r'"\)\s*$', source, re.M)
                declaration = re.search(r'\bclass\s+' + re.escape(suite.stem) + r'\b', source)
                self.assertIsNotNone(tag)
                self.assertIsNotNone(declaration)
                self.assertLess(tag.start(), declaration.start())
