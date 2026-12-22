from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('OpenBench', '0023_profile_superuser_from_user'),
    ]

    operations = [
        migrations.CreateModel(
            name='GpunnueBinpack',
            fields=[
                ('id', models.AutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('name', models.CharField(max_length=128)),
                ('sha256', models.CharField(max_length=64, unique=True)),
                ('filename', models.CharField(max_length=255)),
                ('size', models.BigIntegerField(default=0)),
                ('chunks', models.IntegerField(default=0)),
                ('active', models.BooleanField(default=True)),
                ('offered', models.BooleanField(default=False)),
                ('source', models.JSONField(blank=True, default=dict)),
                ('created', models.DateTimeField(auto_now_add=True)),
                ('updated', models.DateTimeField(auto_now=True)),
            ],
        ),
        migrations.CreateModel(
            name='GpunnueRound',
            fields=[
                ('id', models.AutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('proposal_id', models.CharField(max_length=128, unique=True)),
                ('round_number', models.IntegerField(default=0)),
                ('full_sha256', models.CharField(max_length=64)),
                ('network_sha', models.CharField(blank=True, max_length=8)),
                ('network_name', models.CharField(blank=True, max_length=64)),
                ('size', models.BigIntegerField(default=0)),
                ('arch', models.JSONField(blank=True, default=dict)),
                ('path', models.CharField(blank=True, max_length=1024)),
                ('status', models.CharField(default='pending', max_length=24)),
                ('test_id', models.IntegerField(default=0)),
                ('verdict_reason', models.CharField(blank=True, max_length=1024)),
                ('metrics', models.JSONField(blank=True, default=dict)),
                ('created', models.DateTimeField(auto_now_add=True)),
                ('updated', models.DateTimeField(auto_now=True)),
            ],
        ),
    ]
