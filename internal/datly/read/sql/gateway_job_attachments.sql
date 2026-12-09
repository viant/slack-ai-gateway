SELECT * FROM (SELECT * FROM gateway_job_attachment
#if(($Mode != "key") && ($Mode != "claim") && ($Mode != "recover"))
WHERE 1=0
#end
) gateway_job_attachments