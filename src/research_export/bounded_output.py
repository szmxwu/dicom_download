"""Bounded binary destination for publishers; encoders cannot bypass it through fileno."""
import io,shutil
class OutputLimit(ValueError):pass
class BoundedOutput:
 def __init__(self,path,limit=None,min_free=0):
  self.path=path;self.limit=limit;self.min_free=min_free;self.file=path.open('wb')
 def write(self,data):
  end=self.file.tell()+len(data)
  if self.limit is not None and end>self.limit:raise OutputLimit('publication_size_limit')
  if self.min_free and shutil.disk_usage(self.path.parent).free<self.min_free+len(data):raise OutputLimit('publication_capacity')
  return self.file.write(data)
 def seek(self,offset,whence=0):
  before=self.file.tell();result=self.file.seek(offset,whence)
  if self.limit is not None and result>self.limit:self.file.seek(before);raise OutputLimit('publication_size_limit')
  return result
 def truncate(self,size=None):
  size=self.file.tell() if size is None else size
  if self.limit is not None and size>self.limit:raise OutputLimit('publication_size_limit')
  return self.file.truncate(size)
 def writelines(self,lines):
  for line in lines:self.write(line)
 def fileno(self):raise io.UnsupportedOperation('bounded encoder destination')
 def __getattr__(self,name):return getattr(self.file,name)
 def __enter__(self):return self
 def __exit__(self,*args):self.file.close()
